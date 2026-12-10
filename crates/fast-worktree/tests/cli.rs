//! End-to-end tests for the `fast-worktree` binary, without the network.
//!
//! Each test builds its own world in a temp directory: an upstream
//! repository (default branch `trunk`, so nothing can assume `main`), a
//! clone of it as the main checkout, and fake `npm` / `node` at the front
//! of `PATH` (`flutter` / `dart` too, for the tests that want them). The
//! fake `npm ci` and `npm install` write `node_modules/.package-lock.json`
//! from the lockfile, as the real ones do; every call is logged.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;

const FAKE_NPM: &str = r#"#!/bin/sh
P=$(pwd -P)
echo "$1 $2 $P" >> "$FAKE_NPM_LOG"
# Fails while another call that set the same directory is running: the
# project's own lifecycle writing a file that only one writer may hold.
exclusive() {
  [ -n "$FAKE_NPM_EXCLUSIVE" ] || return 0
  mkdir "$FAKE_NPM_EXCLUSIVE" 2>/dev/null || { echo "fake npm: another lifecycle is running" >&2; exit 1; }
  sleep 0.5
  rmdir "$FAKE_NPM_EXCLUSIVE"
}
# `npm ci --ignore-scripts` of several projects at once: each one waits
# (at most 5 seconds) until $FAKE_NPM_TOGETHER of them have started.
together() {
  [ -n "$FAKE_NPM_RDV" ] || return 0
  mkdir -p "$FAKE_NPM_RDV"; : > "$FAKE_NPM_RDV/$(echo "$P" | tr / _)"
  i=0
  while [ "$(ls "$FAKE_NPM_RDV" | wc -l)" -lt "$FAKE_NPM_TOGETHER" ]; do
    i=$((i + 1)); [ $i -le 100 ] || { echo "fake npm: ci ran alone" >&2; exit 1; }
    sleep 0.05
  done
}
case "$1" in
  ci)
    # Without --ignore-scripts, npm ci runs the project's own lifecycle.
    together
    [ "$2" = "--ignore-scripts" ] || exclusive
    if [ -n "$FAKE_NPM_SLEEP" ]; then sleep "$FAKE_NPM_SLEEP"; fi
    if [ -n "$FAKE_NPM_HOLD" ]; then
      while [ -f "$FAKE_NPM_HOLD" ]; do sleep 0.05; done
      [ -d "${FAKE_NPM_HOLD%/*}" ] || exit 1
    fi
    # Like npm, which resolves its prefix once: write by absolute path.
    if [ -n "$FAKE_NPM_ABS_WRITE" ]; then mkdir -p "$P/node_modules/late"; fi
    if [ -n "$FAKE_NPM_FAIL" ]; then echo "npm ERR! simulated failure" >&2; exit 1; fi
    # An install that exits 0 but leaves no record of the tree.
    if [ -n "$FAKE_NPM_PARTIAL" ]; then mkdir -p node_modules/dep; echo dep > node_modules/dep/index.js; exit 0; fi
    mkdir -p node_modules/.cache node_modules/dep
    cp package-lock.json node_modules/.package-lock.json
    echo cached > node_modules/.cache/tool
    echo dep > node_modules/dep/index.js
    if [ -n "$FAKE_NPM_ABS_LINK" ]; then ln -s "$(pwd -P)" node_modules/dep/abs; fi
    ;;
  install)
    [ "$2" = "--ignore-scripts" ] || exclusive
    [ -d node_modules ] || { echo "fake npm: install without a tree" >&2; exit 1; }
    if [ -n "$FAKE_NPM_INSTALL_REWRITES" ]; then echo '{"rewritten":1}' > package-lock.json; fi
    if [ -z "$FAKE_NPM_INSTALL_STALE" ]; then cp package-lock.json node_modules/.package-lock.json; fi
    echo updated > node_modules/dep/index.js
    ;;
  rebuild)
    exclusive
    shift
    for n in "$@"; do mkdir -p "node_modules/$n" && echo built > "node_modules/$n/built"; done
    if [ -n "$FAKE_NPM_REBUILD_FAIL" ]; then echo "gyp ERR! simulated" >&2; exit 1; fi
    ;;
  config)
    if [ -n "$FAKE_NPM_IGNORE_SCRIPTS" ]; then echo true; else echo false; fi
    ;;
  run)
    exclusive
    if [ -n "$FAKE_NPM_RUN_FAIL" ]; then echo "script failed" >&2; exit 1; fi
    # The first call fails as git does when another process holds the
    # repository's config.
    if [ -n "$FAKE_NPM_RUN_LOCKED_ONCE" ] && [ ! -e "$FAKE_NPM_RUN_LOCKED_ONCE" ]; then
      : > "$FAKE_NPM_RUN_LOCKED_ONCE"
      echo "error: could not lock config file .git/config: File exists" >&2; exit 1
    fi
    ;;
  *) echo "fake npm: unexpected $*" >&2; exit 1 ;;
esac
"#;

/// `flutter` or `dart`: `pub get` writes `.dart_tool/package_config.json`;
/// `--offline` fails when `FAKE_PUB_OFFLINE_FAIL` is set.
const FAKE_PUB: &str = r#"#!/bin/sh
echo "$(basename "$0") $* $(pwd -P)" >> "$FAKE_PUB_LOG"
case "$*" in
  *--offline*) if [ -n "$FAKE_PUB_OFFLINE_FAIL" ]; then echo "offline: no cache" >&2; exit 1; fi ;;
esac
mkdir -p .dart_tool && echo '{}' > .dart_tool/package_config.json
"#;

const FAKE_NODE: &str = "#!/bin/sh\necho v20.0.0\n";

const HOOKS: &str = r#"
[[post_add]]
run = 'echo "post_add $FAST_WORKTREE_PATH|$FAST_WORKTREE_MAIN" >> "$HOOK_LOG"'

[[post_add]]
run = 'echo never >> "$HOOK_LOG"'
requires = "no-such-tool-anywhere"

[[pre_remove]]
run = 'echo "pre_remove $FAST_WORKTREE_PATH|$FAST_WORKTREE_MAIN" >> "$HOOK_LOG"; exit 3'
"#;

fn lockfile(name: &str) -> String {
    lockfile_v(name, "1.0.0")
}

/// A lockfile whose one dependency is at `version`.
fn lockfile_v(name: &str, version: &str) -> String {
    format!(
        r#"{{"name":"{name}","lockfileVersion":3,"requires":true,"packages":{{"":{{"name":"{name}"}},"node_modules/dep":{{"version":"{version}"}}}}}}"#
    )
}

struct World {
    _tmp: TempDir,
    /// Real path of the temp dir (macOS puts it behind a symlink).
    base: PathBuf,
    cache: PathBuf,
}

fn write_exe(p: &Path, body: &str) {
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(p, body).unwrap();
    fs::set_permissions(p, fs::Permissions::from_mode(0o755)).unwrap();
}

impl World {
    fn new() -> World {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let w = World {
            cache: base.join("cache"),
            base,
            _tmp: tmp,
        };
        fs::create_dir_all(w.home()).unwrap();
        write_exe(&w.base.join("bin/npm"), FAKE_NPM);
        write_exe(&w.base.join("bin/node"), FAKE_NODE);

        let up = w.base.join("upstream");
        fs::create_dir_all(&up).unwrap();
        w.git(&up, &["init", "-q", "-b", "trunk"]);
        for (dir, scripts) in [
            ("app", r#","scripts":{"postinstall":"echo hi","test":"x"}"#),
            ("lib", ""),
        ] {
            let d = up.join(dir);
            fs::create_dir_all(&d).unwrap();
            fs::write(
                d.join("package.json"),
                format!(r#"{{"name":"{dir}","version":"1.0.0"{scripts}}}"#),
            )
            .unwrap();
            fs::write(d.join("package-lock.json"), lockfile(dir)).unwrap();
        }
        fs::write(up.join(".gitignore"), "node_modules/\n").unwrap();
        fs::write(up.join(".fast-worktree.toml"), HOOKS).unwrap();
        w.git(&up, &["add", "-A"]);
        w.git(&up, &["commit", "-q", "-m", "init"]);
        w.git(&w.base, &["clone", "-q", "upstream", "main"]);
        w
    }

    fn home(&self) -> PathBuf {
        self.base.join("home")
    }
    fn main(&self) -> PathBuf {
        self.base.join("main")
    }
    fn npm_log(&self) -> String {
        fs::read_to_string(self.base.join("npm.log")).unwrap_or_default()
    }
    fn hook_log(&self) -> String {
        fs::read_to_string(self.base.join("hook.log")).unwrap_or_default()
    }

    fn env(&self, c: &mut Command) {
        c.env_clear()
            .env(
                "PATH",
                format!(
                    "{}:/usr/bin:/bin:/usr/sbin:/sbin",
                    self.base.join("bin").display()
                ),
            )
            .env("HOME", self.home())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@example.com")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@example.com")
            .env("FAST_WORKTREE_CACHE", &self.cache)
            .env("FAKE_NPM_LOG", self.base.join("npm.log"))
            .env("FAKE_PUB_LOG", self.base.join("pub.log"))
            .env("FAKE_POD_LOG", self.base.join("pod.log"))
            .env("FAKE_BUNDLE_LOG", self.base.join("bundle.log"))
            .env("HOOK_LOG", self.base.join("hook.log"));
    }

    fn git(&self, dir: &Path, args: &[&str]) -> String {
        let mut c = Command::new("git");
        self.env(&mut c);
        // Setup uses the runner's Git, with fixture shims first. The actual
        // fast-worktree command still executes in the isolated tool environment.
        if let Some(path) = std::env::var_os("PATH") {
            let dirs = std::iter::once(self.base.join("bin")).chain(std::env::split_paths(&path));
            c.env("PATH", std::env::join_paths(dirs).unwrap());
        }
        let out = c.args(args).current_dir(dir).output().unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    fn fw(&self, dir: &Path, args: &[&str]) -> Run {
        self.fw_with(dir, args, &[])
    }

    fn fw_with(&self, dir: &Path, args: &[&str], extra: &[(&str, &str)]) -> Run {
        let mut c = Command::new(env!("CARGO_BIN_EXE_fast-worktree"));
        self.env(&mut c);
        for (k, v) in extra {
            c.env(k, v);
        }
        Run(c.args(args).current_dir(dir).output().unwrap())
    }

    fn count(&self, needle: &str) -> usize {
        self.npm_log()
            .lines()
            .filter(|l| l.starts_with(needle))
            .count()
    }
}

struct Run(Output);

impl Run {
    fn ok(&self) -> bool {
        self.0.status.success()
    }
    fn out(&self) -> String {
        String::from_utf8_lossy(&self.0.stdout).into_owned()
    }
    fn err(&self) -> String {
        String::from_utf8_lossy(&self.0.stderr).into_owned()
    }
    #[track_caller]
    fn assert_ok(&self) -> &Self {
        assert!(
            self.ok(),
            "stdout:\n{}\nstderr:\n{}",
            self.out(),
            self.err()
        );
        self
    }
    #[track_caller]
    fn assert_fails(&self) -> &Self {
        assert!(!self.ok(), "expected failure; stdout:\n{}", self.out());
        self
    }
}

#[test]
fn add_install_check_remove() {
    let w = World::new();
    let main = w.main();

    // First worktree: nothing to clone from, so npm ci for both projects.
    let r = w.fw(&main, &["add", "../wt1", "-b", "feat1"]);
    r.assert_ok();
    let wt1 = w.base.join("wt1");
    assert!(r.out().contains("worktree added in"), "{}", r.out());
    assert!(r.out().contains("npm ci app ("), "{}", r.out());
    assert!(r.out().contains("npm ci lib ("), "{}", r.out());
    assert!(r.out().contains("deps done in"));
    assert_eq!(w.count("ci "), 2);
    assert!(wt1.join("app/node_modules/.package-lock.json").is_file());
    // The new branch starts from origin's default branch (`trunk`).
    assert_eq!(
        w.git(&wt1, &["rev-parse", "HEAD"]),
        w.git(&main, &["rev-parse", "origin/trunk"])
    );
    // post_add ran with both paths; the one whose tool is missing did not.
    let hooks = w.hook_log();
    assert!(
        hooks.contains(&format!("post_add {}|{}", wt1.display(), main.display())),
        "{hooks}"
    );
    assert!(!hooks.contains("never"));

    // Second worktree: on macOS, cloned from the cache with no npm ci; the
    // project's own postinstall runs again in the clone.
    let r = w.fw(&main, &["add", "../wt2", "-b", "feat2", "origin/trunk"]);
    r.assert_ok();
    let wt2 = w.base.join("wt2");
    if cfg!(target_os = "macos") {
        assert!(r.out().contains("clone  app from "), "{}", r.out());
        assert!(r.out().contains(&w.cache.display().to_string()));
        assert_eq!(w.count("ci "), 2, "{}", w.npm_log());
        assert!(w
            .npm_log()
            .contains(&format!("run postinstall {}", wt2.join("app").display())));
        assert_eq!(
            w.count("run "),
            2,
            "after npm ci in wt1 and the clone in wt2, only in the project that has one"
        );
        assert!(!wt2.join("app/node_modules/.cache").exists());
        assert!(wt2.join("app/node_modules/dep/index.js").is_file());
    } else {
        assert!(r.out().contains("npm ci app ("), "{}", r.out());
        assert_eq!(w.count("ci "), 4);
    }

    // check: lists exactly what is missing and always exits 0.
    let r = w.fw(&wt2, &["check"]);
    r.assert_ok();
    assert_eq!(r.out(), "deps ok (2 projects)\n");
    assert_eq!(w.fw(&wt2, &["check", "--quiet"]).out(), "");
    fs::remove_dir_all(wt2.join("lib/node_modules")).unwrap();
    let r = w.fw(&wt2.join("app"), &["check", "--quiet"]);
    r.assert_ok();
    assert!(r.out().contains("missing deps: lib (npm)\n"), "{}", r.out());
    assert!(!r.out().contains("missing deps: app"));
    let r = w.fw(&w.base, &["check"]);
    r.assert_ok();
    assert_eq!(r.out(), "", "outside a repository: silent");

    // install: skips what is present, restores what is not.
    let r = w.fw(&wt2, &["install"]);
    r.assert_ok();
    assert!(r
        .out()
        .contains("skip   app (node_modules already present)"));
    assert!(
        r.out().contains("clone  lib from ") || r.out().contains("npm ci lib ("),
        "{}",
        r.out()
    );
    assert_eq!(w.fw(&wt2, &["check", "--quiet"]).out(), "");

    // remove: refuses untracked changes, then removes; pre_remove failing
    // does not stop it.
    fs::write(wt2.join("notes.txt"), "wip").unwrap();
    let r = w.fw(&main, &["remove", "../wt2"]);
    r.assert_fails();
    assert!(
        r.err().contains("uncommitted or untracked changes"),
        "{}",
        r.err()
    );
    assert!(wt2.exists());
    fs::remove_file(wt2.join("notes.txt")).unwrap();
    let r = w.fw(&main, &["remove", "../wt2"]);
    r.assert_ok();
    assert!(r.out().contains("deleting in background"));
    assert!(r.err().contains("pre_remove hook(s) failed"), "{}", r.err());
    assert!(!wt2.exists());
    assert!(!w.git(&main, &["worktree", "list"]).contains("wt2"));
    assert!(w
        .hook_log()
        .contains(&format!("pre_remove {}|{}", wt2.display(), main.display())));
    // The branch stays without --delete-branch.
    assert!(w
        .git(&main, &["branch", "--list", "feat2"])
        .contains("feat2"));

    // Refusals: the main checkout, a subdirectory, a locked worktree.
    let r = w.fw(&main, &["remove", "."]);
    r.assert_fails();
    assert!(r.err().contains("main checkout"), "{}", r.err());
    let r = w.fw(&main, &["remove", "../wt1/app"]);
    r.assert_fails();
    assert!(r.err().contains("not a worktree root"), "{}", r.err());
    w.git(&main, &["worktree", "lock", "../wt1"]);
    let r = w.fw(&main, &["remove", "../wt1"]);
    r.assert_fails();
    assert!(r.err().contains("locked"), "{}", r.err());
    w.git(&main, &["worktree", "unlock", "../wt1"]);

    // --delete-branch, run from inside the worktree being removed.
    let r = w.fw(&wt1, &["remove", ".", "--delete-branch"]);
    r.assert_ok();
    assert!(r.out().contains("deleted branch feat1"), "{}", r.out());
    assert!(!wt1.exists());
    assert!(!w
        .git(&main, &["branch", "--list", "feat1"])
        .contains("feat1"));
}

#[test]
fn add_resolves_the_default_branch_when_origin_head_is_unset() {
    let w = World::new();
    let main = w.main();
    w.git(&main, &["remote", "set-head", "origin", "-d"]);
    let r = w.fw(&main, &["add", "../wt", "-b", "x"]);
    r.assert_ok();
    assert_eq!(
        w.git(
            &main,
            &["symbolic-ref", "--short", "refs/remotes/origin/HEAD"]
        )
        .trim(),
        "origin/trunk"
    );
}

#[test]
fn npm_ci_failure_is_reported_per_project() {
    let w = World::new();
    let r = w.fw_with(
        &w.main(),
        &["add", "../wt", "-b", "x"],
        &[("FAKE_NPM_FAIL", "1")],
    );
    r.assert_fails();
    assert!(r.out().contains("FAILED app:"), "{}", r.out());
    assert!(
        r.out().contains("  npm ERR! simulated failure"),
        "{}",
        r.out()
    );
    // The worktree itself was created and can be fixed with `install`.
    let wt = w.base.join("wt");
    assert!(wt.join("app/package.json").is_file());
    w.fw(&wt, &["install", "app"]).assert_ok();
    assert!(wt.join("app/node_modules/.package-lock.json").is_file());
}

#[test]
fn install_only_named_projects() {
    let w = World::new();
    let main = w.main();
    let r = w.fw(&main, &["install", "--root", ".", "lib"]);
    r.assert_ok();
    assert!(r.out().contains("lib"), "{}", r.out());
    assert!(!r.out().contains(" app"), "{}", r.out());
    assert!(main.join("lib/node_modules").is_dir());
    assert!(!main.join("app/node_modules").exists());
    let r = w.fw(&main, &["install", "nope"]);
    r.assert_fails();
    assert!(r.err().contains("no tracked lockfile in nope"));
}

#[test]
fn post_add_failure_fails_the_command() {
    let w = World::new();
    let main = w.main();
    fs::write(
        main.join(".fast-worktree.toml"),
        "[[post_add]]\nrun = \"exit 7\"\nfuture = true\n",
    )
    .unwrap();
    let r = w.fw(&main, &["install"]);
    r.assert_fails();
    assert!(
        r.err().contains("FAILED hook post_add: exit 7"),
        "{}",
        r.err()
    );
    assert!(r.err().contains("unknown key `future`"), "{}", r.err());
}

#[test]
fn requires_is_found_in_cargo_bin_and_put_on_path() {
    let w = World::new();
    let main = w.main();
    write_exe(
        &w.home().join(".cargo/bin/mytool"),
        "#!/bin/sh\necho mytool ran >> \"$HOOK_LOG\"\n",
    );
    fs::write(
        main.join(".fast-worktree.toml"),
        "[[post_add]]\nrun = \"mytool\"\nrequires = \"mytool\"\n",
    )
    .unwrap();
    w.fw(&main, &["install"]).assert_ok();
    assert!(w.hook_log().contains("mytool ran"));
}

#[test]
fn no_config_and_no_lockfiles() {
    let w = World::new();
    let main = w.main();
    fs::remove_file(main.join(".fast-worktree.toml")).unwrap();
    for d in ["app", "lib"] {
        fs::remove_file(main.join(d).join("package-lock.json")).unwrap();
    }
    w.git(&main, &["commit", "-qam", "drop lockfiles"]);
    let r = w.fw(&main, &["install"]);
    r.assert_ok();
    assert!(r.out().contains("no lockfile tracked"));
    assert_eq!(w.hook_log(), "");
    assert_eq!(w.fw(&main, &["check"]).out(), "");
}

#[test]
fn a_lockfile_at_the_repository_root_is_a_project() {
    let w = World::new();
    let main = w.main();
    fs::write(main.join("package.json"), r#"{"name":"root"}"#).unwrap();
    fs::write(main.join("package-lock.json"), lockfile("root")).unwrap();
    w.git(&main, &["add", "-A"]);
    w.git(&main, &["commit", "-qm", "root project"]);

    let r = w.fw(&main, &["check", "--quiet"]);
    assert!(r.out().contains("missing deps: . (npm)\n"), "{}", r.out());
    let r = w.fw(&main, &["install", "."]);
    r.assert_ok();
    assert!(r.out().contains("npm ci . ("), "{}", r.out());
    assert!(main.join("node_modules/.package-lock.json").is_file());
    assert!(!r.out().contains(" app"), "only the named project");

    // A worktree of the same commit gets the root project from the cache
    // (macOS) or from npm ci.
    let r = w.fw(&main, &["add", "../wt", "-b", "x", "HEAD"]);
    r.assert_ok();
    if cfg!(target_os = "macos") {
        // The repository's cache directory (`<name>-<hash>`).
        let from_cache = fs::read_dir(&w.cache)
            .unwrap()
            .flatten()
            .find(|e| e.file_name() != "trash" && e.path().is_dir())
            .unwrap()
            .path();
        assert!(
            r.out()
                .contains(&format!("clone  . from {}/_root/", from_cache.display())),
            "{}",
            r.out()
        );
    } else {
        assert!(r.out().contains("npm ci . ("), "{}", r.out());
    }
    assert!(w.base.join("wt/node_modules/.package-lock.json").is_file());
}

/// The main checkout plus `wt`, a plain `git worktree add` (no installs).
fn with_worktree(w: &World, rel: &str) -> PathBuf {
    let main = w.main();
    let name = rel.rsplit('/').next().unwrap().to_string();
    w.git(&main, &["worktree", "add", "-q", rel, "-b", &name]);
    main.join(rel).canonicalize().unwrap()
}

fn registered(w: &World) -> String {
    w.git(&w.main(), &["worktree", "list", "--porcelain"])
}

#[test]
fn remove_sees_untracked_files_whatever_the_status_config_says() {
    let w = World::new();
    let wt = with_worktree(&w, "../wt");
    w.git(&wt, &["config", "status.showUntrackedFiles", "no"]);
    fs::write(wt.join("notes.txt"), "wip").unwrap();
    assert_eq!(
        w.git(&wt, &["status", "--porcelain"]),
        "",
        "hidden by the config"
    );
    let r = w.fw(&w.main(), &["remove", "../wt"]);
    r.assert_fails();
    assert!(
        r.err().contains("uncommitted or untracked changes"),
        "{}",
        r.err()
    );
    assert!(wt.join("notes.txt").is_file());
}

#[test]
fn remove_unregisters_only_its_own_worktree() {
    let w = World::new();
    let main = w.main();
    // A worktree on a volume that is not mounted right now: its directory
    // is out of sight, so `git worktree prune` would drop it.
    fs::create_dir_all(w.base.join("vol")).unwrap();
    let ext = with_worktree(&w, "../vol/ext");
    let wt = with_worktree(&w, "../wt");
    fs::rename(w.base.join("vol"), w.base.join("vol-unmounted")).unwrap();
    assert!(registered(&w).contains("prunable"), "{}", registered(&w));

    let r = w.fw(&main, &["remove", "../wt"]);
    r.assert_ok();
    assert!(!wt.exists());
    let list = registered(&w);
    assert!(
        !list.contains(&format!("worktree {}\n", wt.display())),
        "{list}"
    );
    assert!(
        list.contains(&format!("worktree {}\n", ext.display())),
        "{list}"
    );

    // Mounted again, it is still a working worktree.
    fs::rename(w.base.join("vol-unmounted"), w.base.join("vol")).unwrap();
    assert_eq!(w.git(&ext, &["status", "--porcelain"]), "");
    assert!(!registered(&w).contains("prunable"), "{}", registered(&w));
}

#[test]
fn remove_refuses_a_worktree_with_another_one_inside() {
    let w = World::new();
    let main = w.main();
    // Ignored for every worktree, so `status` does not show what is inside.
    fs::write(main.join(".git/info/exclude"), ".claude/\n").unwrap();
    let wt = with_worktree(&w, "../wt");
    fs::create_dir_all(wt.join(".claude/worktrees")).unwrap();
    w.git(
        &wt,
        &[
            "worktree",
            "add",
            "-q",
            ".claude/worktrees/inner",
            "-b",
            "inner",
        ],
    );
    let inner = wt.join(".claude/worktrees/inner");
    assert_eq!(w.git(&wt, &["status", "--porcelain"]), "");

    let r = w.fw(&main, &["remove", "../wt"]);
    r.assert_fails();
    assert!(
        r.err().contains("another worktree is inside it"),
        "{}",
        r.err()
    );
    assert!(
        r.err().contains(&inner.display().to_string()),
        "{}",
        r.err()
    );
    assert!(inner.join(".git").exists());
    assert!(
        !w.hook_log().contains("pre_remove"),
        "refused before the hooks"
    );

    // Inner first, then the outer one.
    w.fw(&main, &["remove", &inner.to_string_lossy()])
        .assert_ok();
    w.fw(&main, &["remove", "../wt"]).assert_ok();
    assert!(!wt.exists());
}

#[test]
fn remove_checks_that_the_worktree_can_be_moved_before_the_hooks() {
    // SAFETY: no arguments.
    if unsafe { libc::geteuid() } == 0 {
        return; // root can rename anywhere
    }
    let w = World::new();
    fs::create_dir_all(w.base.join("ro")).unwrap();
    let wt = with_worktree(&w, "../ro/wt");
    let ro = w.base.join("ro");
    fs::set_permissions(&ro, fs::Permissions::from_mode(0o555)).unwrap();
    let r = w.fw(&w.main(), &["remove", "../ro/wt"]);
    fs::set_permissions(&ro, fs::Permissions::from_mode(0o755)).unwrap();
    r.assert_fails();
    assert!(r.err().contains("nothing was removed"), "{}", r.err());
    assert!(r.err().contains("not writable"), "{}", r.err());
    assert!(!w.hook_log().contains("pre_remove"), "{}", w.hook_log());
    assert!(wt.join(".git").is_file());
    assert!(registered(&w).contains(&wt.display().to_string()));
}

#[test]
fn install_redoes_a_node_modules_without_its_record() {
    let w = World::new();
    let main = w.main();
    w.fw(&main, &["add", "../wt", "-b", "x"]).assert_ok();
    let wt = w.base.join("wt");
    // An install interrupted before npm wrote `.package-lock.json`.
    fs::remove_file(wt.join("lib/node_modules/.package-lock.json")).unwrap();
    let r = w.fw(&wt, &["install"]);
    r.assert_ok();
    assert!(
        r.out()
            .contains("note   lib: node_modules has no .package-lock.json, installing again"),
        "{}",
        r.out()
    );
    assert!(r
        .out()
        .contains("skip   app (node_modules already present)"));
    assert!(wt.join("lib/node_modules/.package-lock.json").is_file());
    assert_eq!(w.fw(&wt, &["check", "--quiet"]).out(), "");
}

#[test]
fn worktreeinclude_never_copies_another_repository() {
    let w = World::new();
    let main = w.main();
    fs::write(main.join(".git/info/exclude"), ".claude/\n").unwrap();
    fs::write(main.join(".worktreeinclude"), ".claude/\n").unwrap();
    fs::create_dir_all(main.join(".claude/worktrees")).unwrap();
    fs::write(main.join(".claude/settings.local.json"), "{}\n").unwrap();
    w.git(
        &main,
        &[
            "worktree",
            "add",
            "-q",
            ".claude/worktrees/other",
            "-b",
            "other",
        ],
    );
    w.git(&main, &["init", "-q", ".claude/clone"]);
    fs::write(main.join(".claude/clone/x.txt"), "x\n").unwrap();

    // The new worktree is inside the directory it copies from, too.
    let r = w.fw(
        &main,
        &["add", ".claude/worktrees/new", "-b", "new", "HEAD"],
    );
    r.assert_ok();
    let new = main.join(".claude/worktrees/new");
    assert_eq!(
        fs::read_to_string(new.join(".claude/settings.local.json")).unwrap(),
        "{}\n"
    );
    assert!(
        r.out().contains("copy   .claude/settings.local.json\n"),
        "{}",
        r.out()
    );
    assert!(!new.join(".claude/worktrees/other").exists(), "{}", r.out());
    assert!(!new.join(".claude/worktrees/new").exists(), "{}", r.out());
    assert!(!new.join(".claude/clone").exists(), "{}", r.out());
}

#[test]
fn install_changed_reinstalls_when_a_git_dependency_moves() {
    let w = World::new();
    let main = w.main();
    let lock = |sha: &str| {
        format!(
            r#"{{"name":"lib","lockfileVersion":3,"requires":true,"packages":{{"":{{"name":"lib"}},"node_modules/dep":{{"version":"1.0.0","resolved":"git+ssh://git@example.com/dep.git#{sha}"}}}}}}"#
        )
    };
    w.commit(
        &main,
        &[("lib/package-lock.json", &lock("aaa"))],
        "a git dependency",
    );
    w.fw(&main, &["add", "../wt", "-b", "x", "HEAD"])
        .assert_ok();
    let wt = w.base.join("wt");
    // Another commit of the dependency: same version, no integrity.
    fs::write(wt.join("lib/package-lock.json"), lock("bbb")).unwrap();
    let r = w.fw(&wt, &["install", "--changed", "lib"]);
    r.assert_ok();
    assert!(!r.out().contains("up to date"), "{}", r.out());
    assert!(
        r.out()
            .contains("note   lib: lockfile or Node version changed, installing again"),
        "{}",
        r.out()
    );
    let hidden = fs::read_to_string(wt.join("lib/node_modules/.package-lock.json")).unwrap();
    assert!(hidden.contains("#bbb"), "{hidden}");
}

#[test]
fn check_exits_0_when_its_stdout_is_closed() {
    let w = World::new();
    // Nothing installed in the main checkout: both modes have lines to print.
    let zeros = "0000000000000000000000000000000000000000";
    for args in [
        vec!["check"],
        vec!["check", "--post-checkout", "1111", "2222", "1"],
        vec!["check", "--post-checkout", zeros, "2222", "1"],
    ] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let mut c = Command::new(env!("CARGO_BIN_EXE_fast-worktree"));
        w.env(&mut c);
        let out = c
            .args(&args)
            .current_dir(w.main())
            .stdout(writer)
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap()
            .wait_with_output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stderr), "", "{args:?}");
    }
}

/// Run `fast-worktree` with stdout, and with `close_stderr` stderr too, a
/// pipe whose reader is gone: what `fast-worktree pool status | head -1`
/// does once `head` has its line.
fn fw_closed(w: &World, dir: &Path, args: &[&str], close_stderr: bool) -> Output {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let mut c = Command::new(env!("CARGO_BIN_EXE_fast-worktree"));
    w.env(&mut c);
    c.args(args).current_dir(dir);
    if close_stderr {
        c.stderr(writer.try_clone().unwrap());
    } else {
        c.stderr(std::process::Stdio::piped());
    }
    c.stdout(writer)
        .spawn()
        .unwrap()
        .wait_with_output()
        .unwrap()
}

#[test]
fn commands_do_not_panic_when_their_output_is_closed() {
    let w = World::new();
    let main = w.main();
    w.pool_size(1);
    // A spare and a cache entry, and no refill running in the background.
    w.fw(&main, &["pool", "fill"]).assert_ok();
    for args in [
        vec!["pool", "status"],
        vec!["cache", "ls"],
        vec!["kept", "ls"],
        vec!["hook", "print-config"],
        vec!["wait"],
        vec!["cache", "prune"],
        vec!["kept", "prune"],
    ] {
        let out = fw_closed(&w, &main, &args, false);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!err.contains("panicked"), "{args:?}: {err}");
        assert_eq!(out.status.code(), Some(0), "{args:?}: {err}");
    }
    // An error on a closed stderr is an exit code, not a panic (101).
    let out = fw_closed(&w, &main, &["remove", "../no-such-worktree"], true);
    assert_eq!(out.status.code(), Some(1));
    let out = fw_closed(&w, &main, &["pool", "clear"], true);
    assert_eq!(out.status.code(), Some(0));
    let r = w.fw(&main, &["pool", "status"]);
    assert!(r.out().starts_with("pool   0 of 1 ready"), "{}", r.out());
}

#[cfg(target_os = "macos")]
mod macos {
    use super::*;

    #[test]
    fn a_tree_without_its_record_is_not_cached() {
        let w = World::new();
        let main = w.main();
        let r = w.fw_with(
            &main,
            &["add", "../wt1", "-b", "a"],
            &[("FAKE_NPM_PARTIAL", "1")],
        );
        r.assert_ok();
        assert!(
            r.out()
                .contains("note   app: cache not saved: node_modules has no .package-lock.json"),
            "{}",
            r.out()
        );
        let entries: Vec<_> = walk_dirs(&w.cache)
            .into_iter()
            .filter(|p| p.join("dep").is_dir())
            .collect();
        assert!(entries.is_empty(), "{entries:?}");
        // The next worktree neither clones the cache nor wt1's tree.
        let r = w.fw(&main, &["add", "../wt2", "-b", "b"]);
        r.assert_ok();
        assert!(r.out().contains("npm ci app ("), "{}", r.out());
        assert!(r.out().contains("npm ci lib ("), "{}", r.out());
    }

    #[test]
    fn clones_from_a_matching_worktree_but_not_a_stale_one() {
        let w = World::new();
        let main = w.main();
        w.fw(&main, &["add", "../wt1", "-b", "a"]).assert_ok();
        let wt1 = w.base.join("wt1");
        // Make wt1's lib tree stale: its record no longer matches the lockfile.
        fs::write(
            wt1.join("lib/node_modules/.package-lock.json"),
            r#"{"packages":{"node_modules/dep":{"version":"0.9.0"}}}"#,
        )
        .unwrap();
        let r = w.fw_with(
            &main,
            &["add", "../wt2", "-b", "b"],
            &[(
                "FAST_WORKTREE_CACHE",
                w.base.join("cache2").to_str().unwrap(),
            )],
        );
        r.assert_ok();
        assert!(
            r.out().contains(&format!(
                "clone  app from {}",
                wt1.join("app/node_modules").display()
            )),
            "{}",
            r.out()
        );
        assert!(r.out().contains("npm ci lib ("), "{}", r.out());
        // The clone was saved to the cache, without .cache.
        let entries: Vec<_> = walk_dirs(&w.base.join("cache2"))
            .into_iter()
            .filter(|p| p.join(".package-lock.json").is_file())
            .collect();
        assert_eq!(entries.len(), 2, "{entries:?}");
        for e in entries {
            assert!(!e.join(".cache").exists());
            let name = e.file_name().unwrap().to_string_lossy().into_owned();
            assert!(name.ends_with("-v20.0.0"), "{name}");
            assert_eq!(name.len(), 16 + "-v20.0.0".len());
        }
    }

    #[test]
    fn an_absolute_symlink_falls_back_to_npm_ci() {
        let w = World::new();
        let main = w.main();
        w.fw(&main, &["add", "../wt1", "-b", "a"]).assert_ok();
        let wt1 = w.base.join("wt1");
        std::os::unix::fs::symlink(&wt1, wt1.join("app/node_modules/dep/abs")).unwrap();
        let r = w.fw_with(
            &main,
            &["add", "../wt2", "-b", "b"],
            &[(
                "FAST_WORKTREE_CACHE",
                w.base.join("cache2").to_str().unwrap(),
            )],
        );
        r.assert_ok();
        assert!(
            r.out()
                .contains("note   app: absolute symlink in node_modules, not cloned"),
            "{}",
            r.out()
        );
        assert!(r.out().contains("npm ci app ("), "{}", r.out());
        assert!(!w.base.join("wt2/app/node_modules/dep/abs").exists());
    }

    fn walk_dirs(root: &Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(d) = stack.pop() {
            for e in fs::read_dir(&d).into_iter().flatten().flatten() {
                if e.file_type().unwrap().is_dir() {
                    stack.push(e.path());
                    out.push(e.path());
                }
            }
        }
        out
    }
}

// ---- v0.2 ----

impl World {
    /// Write files under `dir` and commit everything.
    fn commit(&self, dir: &Path, files: &[(&str, &str)], msg: &str) {
        for (f, body) in files {
            let p = dir.join(f);
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            fs::write(p, body).unwrap();
        }
        self.git(dir, &["add", "-A"]);
        self.git(dir, &["commit", "-qm", msg]);
    }

    /// Run git without asserting success, capturing its output (hooks
    /// included).
    fn git_run(&self, dir: &Path, args: &[&str], extra: &[(&str, &str)]) -> Run {
        let mut c = Command::new("git");
        self.env(&mut c);
        for (k, v) in extra {
            c.env(k, v);
        }
        Run(c.args(args).current_dir(dir).output().unwrap())
    }

    /// `PATH` with `dirs` (under the world) between the fake npm and the
    /// system.
    fn path_with(&self, dirs: &[&str]) -> String {
        let mut parts = vec![self.base.join("bin").display().to_string()];
        parts.extend(dirs.iter().map(|d| self.base.join(d).display().to_string()));
        parts.push("/usr/bin:/bin:/usr/sbin:/sbin".into());
        parts.join(":")
    }

    /// The cache entries of one project directory (slug) of the repository.
    #[cfg(target_os = "macos")]
    fn entries_in(&self, cache: &Path, slug: &str) -> Vec<PathBuf> {
        let Some(repo) = fs::read_dir(cache)
            .into_iter()
            .flatten()
            .flatten()
            .find(|e| e.file_name() != "trash" && e.path().is_dir())
        else {
            return Vec::new();
        };
        let mut v: Vec<PathBuf> = fs::read_dir(repo.path().join(slug))
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        v.sort();
        v
    }
}

impl Run {
    /// stdout and stderr together.
    fn all(&self) -> String {
        format!("{}{}", self.out(), self.err())
    }
}

#[track_caller]
fn status_is_clean(w: &World, dir: &Path) {
    assert_eq!(
        w.git(dir, &["status", "--porcelain"]),
        "",
        "{}",
        dir.display()
    );
}

#[test]
fn worktreeinclude_copies_only_ignored_matches() {
    let w = World::new();
    let main = w.main();
    w.commit(
        &main,
        &[
            (
                ".gitignore",
                "node_modules/\n.env\n.env.local\nconfig/\nlogs/\n",
            ),
            (
                ".worktreeinclude",
                "# copied into new worktrees\n.env*\nconfig/\n",
            ),
            (".env.example", "committed\n"),
        ],
        "include",
    );
    // A branch that tracks a file the main checkout has as ignored.
    w.git(&main, &["switch", "-qc", "with-local"]);
    fs::write(main.join(".env.local"), "from branch\n").unwrap();
    fs::create_dir_all(main.join("config")).unwrap();
    fs::write(main.join("config/app.json"), "from branch\n").unwrap();
    w.git(&main, &["add", "-f", ".env.local", "config/app.json"]);
    w.git(&main, &["commit", "-qm", "track .env.local"]);
    w.git(&main, &["switch", "-q", "trunk"]);
    for (f, body) in [
        (".env", "main env\n"),
        (".env.local", "main local\n"),
        (".env.draft", "untracked, not ignored\n"),
        (".env.example", "modified, tracked\n"),
        ("app/.env", "app env\n"),
        ("config/db.json", "{}\n"),
        ("logs/.env.old", "in a directory no pattern reaches\n"),
        ("node_modules/pkg/.env", "a dependency's own\n"),
    ] {
        let p = main.join(f);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, body).unwrap();
    }

    let r = w.fw(&main, &["add", "../wt", "-b", "x", "HEAD"]);
    r.assert_ok();
    let wt = w.base.join("wt");
    for line in [
        "copy   .env\n",
        "copy   .env.local\n",
        "copy   app/.env\n",
        "copy   config\n",
    ] {
        assert!(r.out().contains(line), "{line}: {}", r.out());
    }
    let read = |p: &str| fs::read_to_string(wt.join(p)).unwrap();
    assert_eq!(read(".env"), "main env\n");
    assert_eq!(read(".env.local"), "main local\n");
    assert_eq!(read("app/.env"), "app env\n");
    assert_eq!(read("config/db.json"), "{}\n");
    assert_eq!(read(".env.example"), "committed\n", "tracked: not copied");
    assert!(!wt.join(".env.draft").exists(), "not ignored");
    assert!(!wt.join("logs").exists());
    assert!(!wt.join("node_modules").exists());
    status_is_clean(&w, &wt);

    // What the new worktree already has is kept.
    let r = w.fw(&main, &["add", "../wt2", "-b", "y", "with-local"]);
    r.assert_ok();
    assert!(
        r.out()
            .contains("keep   .env.local (already in the worktree)"),
        "{}",
        r.out()
    );
    // A directory both sides have is merged: its other files still come.
    assert!(r.out().contains("copy   config/db.json\n"), "{}", r.out());
    let wt2 = w.base.join("wt2");
    assert_eq!(
        fs::read_to_string(wt2.join(".env.local")).unwrap(),
        "from branch\n"
    );
    assert_eq!(
        fs::read_to_string(wt2.join("config/app.json")).unwrap(),
        "from branch\n"
    );
    assert_eq!(
        fs::read_to_string(wt2.join("config/db.json")).unwrap(),
        "{}\n"
    );
    assert_eq!(fs::read_to_string(wt2.join(".env")).unwrap(), "main env\n");
    status_is_clean(&w, &wt2);
}

#[test]
fn flutter_and_dart_projects() {
    let w = World::new();
    let main = w.main();
    w.commit(
        &main,
        &[
            (".gitignore", "node_modules/\n.dart_tool/\n"),
            ("mobile/pubspec.yaml", "name: mobile\n"),
            ("mobile/pubspec.lock", "packages: {}\n"),
            // A path dependency of mobile: no lockfile, not a project.
            ("mobile/pkg/pubspec.yaml", "name: pkg\n"),
        ],
        "mobile",
    );
    write_exe(&w.base.join("flutter-bin/flutter"), FAKE_PUB);
    write_exe(&w.base.join("dart-bin/dart"), FAKE_PUB);
    let flutter = w.path_with(&["flutter-bin", "dart-bin"]);
    let dart = w.path_with(&["dart-bin"]);
    let mobile = main.join("mobile");
    let pub_log = || fs::read_to_string(w.base.join("pub.log")).unwrap_or_default();

    let r = w.fw(&main, &["check", "--quiet"]);
    assert!(
        r.out().contains("missing deps: mobile (pub)\n"),
        "{}",
        r.out()
    );
    assert!(!r.out().contains("pkg"));

    // No SDK: a note, not a failure.
    let r = w.fw(&main, &["install", "mobile"]);
    r.assert_ok();
    assert!(
        r.out()
            .contains("note   mobile: neither flutter nor dart is installed, skipped"),
        "{}",
        r.out()
    );

    // flutter, offline first.
    let r = w.fw_with(&main, &["install", "mobile"], &[("PATH", &flutter)]);
    r.assert_ok();
    assert!(r.out().contains("pub get mobile (flutter, "), "{}", r.out());
    assert_eq!(
        pub_log(),
        format!("flutter pub get --offline {}\n", mobile.display())
    );
    assert!(mobile.join(".dart_tool/package_config.json").is_file());
    assert!(!mobile.join("pkg/.dart_tool").exists());
    assert!(!w.fw(&main, &["check", "--quiet"]).out().contains("mobile"));
    let r = w.fw_with(&main, &["install", "mobile"], &[("PATH", &flutter)]);
    assert!(r
        .out()
        .contains("skip   mobile (.dart_tool already present)"));

    // The offline attempt fails: online.
    fs::remove_dir_all(mobile.join(".dart_tool")).unwrap();
    let r = w.fw_with(
        &main,
        &["install", "mobile"],
        &[("PATH", &flutter), ("FAKE_PUB_OFFLINE_FAIL", "1")],
    );
    r.assert_ok();
    assert!(
        r.out().contains("pub get mobile (flutter, online, "),
        "{}",
        r.out()
    );
    assert!(pub_log().ends_with(&format!(
        "flutter pub get --offline {0}\nflutter pub get {0}\n",
        mobile.display()
    )));

    // dart only.
    fs::remove_dir_all(mobile.join(".dart_tool")).unwrap();
    let r = w.fw_with(&main, &["install", "mobile"], &[("PATH", &dart)]);
    r.assert_ok();
    assert!(r.out().contains("pub get mobile (dart, "), "{}", r.out());
    assert!(pub_log().ends_with(&format!("dart pub get {}\n", mobile.display())));

    // --changed: a new lockfile is fetched again, once.
    w.commit(
        &main,
        &[("mobile/pubspec.lock", "packages: {a: 1}\n")],
        "bump",
    );
    let r = w.fw_with(
        &main,
        &["install", "--changed", "mobile"],
        &[("PATH", &dart)],
    );
    assert!(r.out().contains("pub get mobile (dart, "), "{}", r.out());
    let r = w.fw_with(
        &main,
        &["install", "--changed", "mobile"],
        &[("PATH", &dart)],
    );
    assert!(
        r.out().contains("skip   mobile (up to date)"),
        "{}",
        r.out()
    );
}

#[test]
fn post_checkout_hook_clones_only_into_new_worktrees() {
    let w = World::new();
    let main = w.main();
    std::os::unix::fs::symlink(
        env!("CARGO_BIN_EXE_fast-worktree"),
        w.base.join("bin/fast-worktree"),
    )
    .unwrap();
    // The hook as the README shows it.
    write_exe(
        &main.join(".git/hooks/post-checkout"),
        "#!/bin/sh\ncommand -v fast-worktree >/dev/null 2>&1 && fast-worktree check --post-checkout \"$@\" || true\n",
    );

    // `add` tells the hook to stand aside and installs once.
    let r = w.fw(&main, &["add", "../wt1", "-b", "a"]);
    r.assert_ok();
    assert_eq!(w.count("ci "), 2, "{}", w.npm_log());
    assert!(!r.all().contains("missing deps"), "{}", r.all());

    // A plain `git worktree add`: clones what it can, never installs.
    let r = w.git_run(
        &main,
        &["worktree", "add", "../wt2", "-b", "b", "origin/trunk"],
        &[],
    );
    r.assert_ok();
    let wt2 = w.base.join("wt2");
    if cfg!(target_os = "macos") {
        assert!(r.all().contains("clone  app from "), "{}", r.all());
        assert!(wt2.join("app/node_modules/.package-lock.json").is_file());
        assert!(wt2.join("lib/node_modules/.package-lock.json").is_file());
        assert!(!r.all().contains("missing deps"), "{}", r.all());
    } else {
        assert!(r.all().contains("missing deps: app (npm)"), "{}", r.all());
        assert!(!wt2.join("app/node_modules").exists());
    }
    assert_eq!(w.count("ci "), 2, "{}", w.npm_log());
    assert_eq!(w.count("install "), 0, "{}", w.npm_log());

    // `git switch`: only lists.
    let _ = fs::remove_dir_all(wt2.join("lib/node_modules"));
    let npm_calls = w.npm_log().lines().count();
    let r = w.git_run(&wt2, &["switch", "-qc", "c"], &[]);
    r.assert_ok();
    assert!(r.all().contains("missing deps: lib (npm)"), "{}", r.all());
    assert!(!wt2.join("lib/node_modules").exists());
    assert_eq!(w.npm_log().lines().count(), npm_calls, "{}", w.npm_log());

    // CI, FAST_WORKTREE_SKIP: nothing at all.
    for (k, v) in [("CI", "true"), ("FAST_WORKTREE_SKIP", "1")] {
        let path = format!("../wt-{k}");
        let r = w.git_run(
            &main,
            &["worktree", "add", &path, "-b", k, "origin/trunk"],
            &[(k, v)],
        );
        r.assert_ok();
        assert!(!r.all().contains("deps"), "{k}: {}", r.all());
        assert!(!w.base.join(format!("wt-{k}/app/node_modules")).exists());
    }

    // A lockfile nothing can be cloned for: listed, not installed.
    w.commit(
        &main,
        &[("app/package-lock.json", &lockfile_v("app", "2.0.0"))],
        "bump",
    );
    let r = w.git_run(
        &main,
        &["worktree", "add", "../wt3", "-b", "d", "HEAD"],
        &[],
    );
    r.assert_ok();
    assert!(r.all().contains("missing deps: app (npm)"), "{}", r.all());
    assert!(
        r.all().contains("run `fast-worktree install`"),
        "{}",
        r.all()
    );
    assert!(!w.base.join("wt3/app/node_modules").exists());
    assert_eq!(w.count("ci "), 2, "{}", w.npm_log());
    assert_eq!(w.count("install "), 0, "{}", w.npm_log());

    // Called directly, outside a repository, it still exits 0.
    w.fw(&w.base, &["check", "--post-checkout", "0", "0", "1"])
        .assert_ok();
}

#[test]
fn cache_ls_and_prune() {
    let w = World::new();
    let main = w.main();
    let r = w.fw(&main, &["cache", "ls"]);
    r.assert_ok();
    assert!(r.out().starts_with("cache is empty"), "{}", r.out());

    let old = w.cache.join("app-1234abcd/_root/aaaaaaaaaaaaaaaa-v20.0.0");
    let new = w
        .cache
        .join("app-1234abcd/packages__web/bbbbbbbbbbbbbbbb-v20.0.0");
    fs::create_dir_all(&old).unwrap();
    fs::create_dir_all(&new).unwrap();
    fs::write(
        w.cache
            .join("app-1234abcd/packages__web/bbbbbbbbbbbbbbbb-v20.0.0.ok"),
        "",
    )
    .unwrap();
    fs::create_dir_all(w.cache.join("trash/1-1-1-x")).unwrap();
    let old_marker = w
        .cache
        .join("app-1234abcd/_root/aaaaaaaaaaaaaaaa-v20.0.0.ok");
    fs::write(&old_marker, "").unwrap();
    // Noon, so that the UTC date is the same in every time zone.
    let t = Command::new("touch")
        .args(["-t", "202001011200"])
        .arg(&old)
        .status()
        .unwrap();
    assert!(t.success());

    let r = w.fw(&main, &["cache", "ls"]);
    r.assert_ok();
    let out = r.out();
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 4, "{out}");
    assert!(lines[0].starts_with("REPO "), "{out}");
    assert!(
        lines[1].starts_with("app-1234abcd  .             aaaaaaaaaaaaaaaa-v20.0.0  2020-01-01 ("),
        "{out}"
    );
    assert!(lines[2].contains("  packages/web  "), "{out}");
    assert!(lines[3].starts_with("2 entries in "), "{out}");

    let r = w.fw(&main, &["cache", "prune"]);
    r.assert_ok();
    assert!(
        r.out()
            .contains("pruned app-1234abcd  .  aaaaaaaaaaaaaaaa-v20.0.0\n"),
        "{}",
        r.out()
    );
    assert!(r
        .out()
        .contains("pruned 1 entry unused for more than 7 days"));
    assert!(!old.exists());
    assert!(!old_marker.exists());
    assert!(new.exists());

    let r = w.fw(&main, &["cache", "prune", "--older-than", "0"]);
    r.assert_ok();
    assert!(r.out().contains("pruned 1 entry "), "{}", r.out());
    assert!(w
        .fw(&main, &["cache", "ls"])
        .out()
        .starts_with("cache is empty"));
}

#[test]
fn cache_prune_keeps_what_the_budget_variables_ask_for() {
    let w = World::new();
    let main = w.main();
    let proj = w.cache.join("app-1234abcd/_root");
    let keys = [
        "aaaaaaaaaaaaaaaa-v20.0.0",
        "bbbbbbbbbbbbbbbb-v20.0.0",
        "cccccccccccccccc-v20.0.0",
    ];
    for (i, k) in keys.iter().enumerate() {
        let e = proj.join(k);
        fs::create_dir_all(e.join("pkg")).unwrap();
        fs::write(e.join("pkg/index.js"), "x".repeat(20_000)).unwrap();
        fs::write(proj.join(format!("{k}.ok")), "").unwrap();
        // Used 1, 2 and 3 hours ago: none of them in use.
        let ago = Duration::from_secs(3_600 * (i as u64 + 1));
        fs::File::open(&e)
            .unwrap()
            .set_modified(SystemTime::now() - ago)
            .unwrap();
    }
    let there = || keys.map(|k| proj.join(k).is_dir());

    let r = w.fw_with(
        &main,
        &["cache", "prune"],
        &[("FAST_WORKTREE_CACHE_MAX_GENERATIONS", "0")],
    );
    r.assert_ok();
    assert!(r.out().contains("pruned 0 entries "), "{}", r.out());
    assert!(r.out().contains("keeping every generation"), "{}", r.out());
    assert_eq!(there(), [true, true, true]);

    let r = w.fw_with(
        &main,
        &["cache", "prune"],
        &[("FAST_WORKTREE_CACHE_MAX_GENERATIONS", "1")],
    );
    r.assert_ok();
    assert!(r.out().contains("pruned 2 entries "), "{}", r.out());
    assert_eq!(
        there(),
        [true, false, false],
        "the most recently used stays"
    );
    assert!(!proj.join(format!("{}.ok", keys[1])).exists());

    // A value that is not a number: said, and the default (6 GiB) used.
    let r = w.fw_with(
        &main,
        &["cache", "prune"],
        &[("FAST_WORKTREE_CACHE_MAX_GB", "lots")],
    );
    r.assert_ok();
    assert!(
        r.err()
            .contains("FAST_WORKTREE_CACHE_MAX_GB is not a number"),
        "{}",
        r.err()
    );
    assert_eq!(there(), [true, false, false]);
    // The entry was measured and its size recorded.
    let size = fs::read_to_string(proj.join(format!("{}.size", keys[0]))).unwrap();
    assert!(size.trim().parse::<u64>().unwrap() >= 20_000, "{size}");

    // A cap below it: the least recently used goes, here the last one.
    let r = w.fw_with(
        &main,
        &["cache", "prune"],
        &[("FAST_WORKTREE_CACHE_MAX_GB", "0.00001")],
    );
    r.assert_ok();
    assert!(r.out().contains("pruned 1 entry "), "{}", r.out());
    assert_eq!(there(), [false, false, false]);
    assert!(!proj.join(format!("{}.size", keys[0])).exists());
}

#[test]
fn remove_delete_branch_refuses_an_unmerged_branch_before_removing() {
    let w = World::new();
    let main = w.main();
    w.fw(&main, &["add", "../wt", "-b", "feat"]).assert_ok();
    let wt = w.base.join("wt");
    w.commit(&wt, &[("new.txt", "x")], "work");
    let r = w.fw(&main, &["remove", "../wt", "--delete-branch"]);
    r.assert_fails();
    assert!(
        r.err()
            .contains("branch feat is not merged into origin/trunk"),
        "{}",
        r.err()
    );
    assert!(r.err().contains("nothing was removed"), "{}", r.err());
    assert!(wt.join("new.txt").is_file());
    assert!(!w.hook_log().contains("pre_remove"), "refused before hooks");
    w.fw(&main, &["remove", "../wt"]).assert_ok();
    assert!(!wt.exists());
    // git agrees: `git branch -d` keeps it.
    assert!(!w.git_run(&main, &["branch", "-d", "feat"], &[]).ok());

    // Without an upstream, origin's default branch and the local one decide.
    w.fw(&main, &["add", "../wt2", "-b", "local", "HEAD"])
        .assert_ok();
    let wt2 = w.base.join("wt2");
    w.commit(&wt2, &[("new.txt", "x")], "work");
    let r = w.fw(&main, &["remove", "../wt2", "--delete-branch"]);
    r.assert_fails();
    assert!(
        r.err()
            .contains("branch local is not merged into origin/trunk or trunk; nothing was removed"),
        "{}",
        r.err()
    );
    assert!(wt2.exists());
    w.fw(&main, &["remove", "../wt2"]).assert_ok();
    assert!(!w.git_run(&main, &["branch", "-d", "local"], &[]).ok());
}

#[test]
fn install_changed_reinstalls_only_what_changed() {
    let w = World::new();
    let main = w.main();
    w.fw(&main, &["add", "../wt", "-b", "a"]).assert_ok();
    let wt = w.base.join("wt");
    let bumped = lockfile_v("app", "1.1.0");
    w.commit(&wt, &[("app/package-lock.json", &bumped)], "bump");

    let r = w.fw(&wt, &["install"]);
    assert!(r
        .out()
        .contains("skip   app (node_modules already present)"));
    let r = w.fw(&wt, &["install", "--changed"]);
    r.assert_ok();
    assert!(
        r.out()
            .contains("note   app: lockfile or Node version changed, installing again"),
        "{}",
        r.out()
    );
    if cfg!(target_os = "macos") {
        assert!(r.out().contains("delta  app from "), "{}", r.out());
    } else {
        assert!(r.out().contains("npm ci app ("), "{}", r.out());
    }
    assert!(r.out().contains("skip   lib (up to date)"), "{}", r.out());
    assert_eq!(
        fs::read_to_string(wt.join("app/node_modules/.package-lock.json")).unwrap(),
        bumped
    );
    let r = w.fw(&wt, &["install", "--changed"]);
    assert!(r.out().contains("skip   app (up to date)"), "{}", r.out());
}

#[cfg(target_os = "macos")]
mod macos_v02 {
    use super::*;

    #[test]
    fn a_changed_lockfile_is_installed_on_top_of_the_latest_entry() {
        let w = World::new();
        let main = w.main();
        w.fw(&main, &["add", "../wt1", "-b", "a"]).assert_ok();
        let v11 = lockfile_v("app", "1.1.0");
        w.commit(&main, &[("app/package-lock.json", &v11)], "bump app");

        let r = w.fw(&main, &["add", "../wt2", "-b", "b", "HEAD"]);
        r.assert_ok();
        let wt2 = w.base.join("wt2");
        assert!(
            r.out()
                .contains(&format!("delta  app from {}/", w.cache.display())),
            "{}",
            r.out()
        );
        assert!(r.out().contains("clone  lib from "), "{}", r.out());
        assert_eq!(w.count("ci "), 2, "{}", w.npm_log());
        assert!(w.npm_log().contains(&format!(
            "install --ignore-scripts {}",
            wt2.join("app").display()
        )));
        assert_eq!(
            fs::read_to_string(wt2.join("app/node_modules/.package-lock.json")).unwrap(),
            v11
        );
        assert_eq!(
            fs::read_to_string(wt2.join("app/node_modules/dep/index.js")).unwrap(),
            "updated\n"
        );
        let entries = w.entries_in(&w.cache, "app");
        assert_eq!(entries.len(), 2, "{entries:?}");
        status_is_clean(&w, &wt2);

        // The result was cached: the next worktree clones it.
        let r = w.fw(&main, &["add", "../wt3", "-b", "c", "HEAD"]);
        assert!(r.out().contains("clone  app from "), "{}", r.out());
        assert_eq!(w.count("install "), 1);

        // npm install rewrote the lockfile: npm ci, and the lockfile is back.
        let v12 = lockfile_v("app", "1.2.0");
        w.commit(&main, &[("app/package-lock.json", &v12)], "bump again");
        let r = w.fw_with(
            &main,
            &["add", "../wt4", "-b", "d", "HEAD"],
            &[("FAKE_NPM_INSTALL_REWRITES", "1")],
        );
        r.assert_ok();
        assert!(
            r.out().contains(
                "note   app: npm install changed package-lock.json, falling back to npm ci"
            ),
            "{}",
            r.out()
        );
        assert!(r.out().contains("npm ci app ("), "{}", r.out());
        let wt4 = w.base.join("wt4");
        assert_eq!(
            fs::read_to_string(wt4.join("app/package-lock.json")).unwrap(),
            v12
        );
        status_is_clean(&w, &wt4);
        assert_eq!(w.count("ci "), 3);

        // npm install left a tree that does not match: npm ci.
        let v13 = lockfile_v("app", "1.3.0");
        w.commit(&main, &[("app/package-lock.json", &v13)], "and again");
        let r = w.fw_with(
            &main,
            &["add", "../wt5", "-b", "e", "HEAD"],
            &[("FAKE_NPM_INSTALL_STALE", "1")],
        );
        r.assert_ok();
        assert!(
            r.out().contains(
                "note   app: npm install left a tree that differs from package-lock.json, \
                 falling back to npm ci"
            ),
            "{}",
            r.out()
        );
        assert_eq!(w.count("ci "), 4);
        assert_eq!(
            fs::read_to_string(w.base.join("wt5/app/node_modules/.package-lock.json")).unwrap(),
            v13
        );
    }

    #[test]
    fn skip_lifecycle_when_the_inputs_are_unchanged() {
        let w = World::new();
        let main = w.main();
        let cfg = format!(
            "{HOOKS}\n[[skip_lifecycle]]\ndir = \"app\"\nscript = \"postinstall\"\n\
             if_equal = [[\"gen-input.txt\", \"node_modules/dep/index.js\"]]\n"
        );
        // The fake npm ci writes "dep\n" to node_modules/dep/index.js.
        w.commit(
            &main,
            &[
                (".fast-worktree.toml", &cfg),
                ("app/gen-input.txt", "dep\n"),
            ],
            "skip rule",
        );
        w.fw(&main, &["add", "../wt1", "-b", "a", "HEAD"])
            .assert_ok();
        let r = w.fw(&main, &["add", "../wt2", "-b", "b", "HEAD"]);
        r.assert_ok();
        assert!(
            r.out()
                .contains("note   app: postinstall skipped, inputs unchanged"),
            "{}",
            r.out()
        );
        assert!(r.out().contains("clone  app from "), "{}", r.out());
        // Only after wt1's npm ci, which runs every script.
        assert_eq!(w.count("run "), 1, "{}", w.npm_log());

        w.commit(
            &main,
            &[("app/gen-input.txt", "changed\n")],
            "input changed",
        );
        let r = w.fw(&main, &["add", "../wt3", "-b", "c", "HEAD"]);
        r.assert_ok();
        assert!(!r.out().contains("skipped"), "{}", r.out());
        assert_eq!(w.count("run postinstall"), 2, "{}", w.npm_log());
    }

    #[test]
    fn cache_entries_are_scanned_once_when_stored() {
        let w = World::new();
        let main = w.main();
        w.fw(&main, &["add", "../wt1", "-b", "a"]).assert_ok();
        let entry = w.entries_in(&w.cache, "app").pop().unwrap();
        let marker = PathBuf::from(format!("{}.ok", entry.display()));
        assert!(marker.is_file());
        let lib = &w.entries_in(&w.cache, "lib")[0];
        assert!(PathBuf::from(format!("{}.ok", lib.display())).is_file());

        // With the marker, a clone does not walk the tree: a symlink planted
        // in the entry afterwards comes through.
        std::os::unix::fs::symlink(&w.base, entry.join("dep/abs")).unwrap();
        let r = w.fw(&main, &["add", "../wt2", "-b", "b"]);
        r.assert_ok();
        assert!(r.out().contains("clone  app from "), "{}", r.out());
        assert!(w
            .base
            .join("wt2/app/node_modules/dep/abs")
            .symlink_metadata()
            .is_ok());

        // Without it, the tree is walked and the clone refused.
        fs::remove_file(&marker).unwrap();
        let r = w.fw(&main, &["add", "../wt3", "-b", "c"]);
        r.assert_ok();
        assert!(
            r.out()
                .contains("note   app: absolute symlink in node_modules, not cloned"),
            "{}",
            r.out()
        );
        assert!(r.out().contains("npm ci app ("), "{}", r.out());
        assert!(w
            .base
            .join("wt3/app/node_modules/dep/abs")
            .symlink_metadata()
            .is_err());

        // A tree with an absolute symlink is not cached.
        let cache2 = w.base.join("cache2");
        w.commit(
            &main,
            &[("app/package-lock.json", &lockfile_v("app", "3.0.0"))],
            "bump",
        );
        let r = w.fw_with(
            &main,
            &["add", "../wt4", "-b", "d", "HEAD"],
            &[
                ("FAST_WORKTREE_CACHE", cache2.to_str().unwrap()),
                ("FAKE_NPM_ABS_LINK", "1"),
            ],
        );
        r.assert_ok();
        assert!(
            r.out()
                .contains("note   app: cache not saved: absolute symlink in node_modules"),
            "{}",
            r.out()
        );
        assert!(w.entries_in(&cache2, "app").is_empty());
    }

    #[test]
    fn a_failing_lifecycle_script_discards_the_clone() {
        let w = World::new();
        let main = w.main();
        w.fw(&main, &["add", "../wt1", "-b", "a"]).assert_ok();
        let r = w.fw_with(
            &main,
            &["add", "../wt2", "-b", "b"],
            &[("FAKE_NPM_RUN_FAIL", "1")],
        );
        r.assert_fails();
        assert!(r.out().contains("FAILED app:"), "{}", r.out());
        assert!(
            r.out().contains("npm run postinstall failed after clone"),
            "{}",
            r.out()
        );
        let wt2 = w.base.join("wt2");
        assert!(!wt2.join("app/node_modules").exists());
        assert!(wt2.join("lib/node_modules").is_dir());
        let r = w.fw(&wt2, &["install"]);
        r.assert_ok();
        assert!(r.out().contains("clone  app from "), "{}", r.out());
    }
}

// ---- v0.2: the pool and the Claude Code hooks ----

impl World {
    /// Turn the pool on in the user-wide config.
    fn pool_size(&self, n: u32) {
        let p = self.home().join(".config/fast-worktree/config.toml");
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, format!("[pool]\nsize = {n}\n")).unwrap();
    }

    /// `<cache>/<repo>/pool`.
    fn pool_dir(&self) -> PathBuf {
        let repo = fs::read_dir(&self.cache)
            .unwrap()
            .flatten()
            .find(|e| e.file_name() != "trash" && e.path().join("pool").is_dir())
            .expect("a pool directory")
            .path();
        repo.join("pool")
    }

    /// The ready spares.
    fn spares(&self) -> Vec<PathBuf> {
        let mut v: Vec<PathBuf> = fs::read_dir(self.pool_dir())
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("wt-"))
            .map(|e| e.path())
            .collect();
        v.sort();
        v
    }

    /// Run fast-worktree with `input` on stdin.
    fn fw_stdin(&self, dir: &Path, args: &[&str], input: &str, extra: &[(&str, &str)]) -> Run {
        use std::io::Write;
        let mut c = Command::new(env!("CARGO_BIN_EXE_fast-worktree"));
        self.env(&mut c);
        for (k, v) in extra {
            c.env(k, v);
        }
        let mut child = c
            .args(args)
            .current_dir(dir)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        Run(child.wait_with_output().unwrap())
    }

    fn hook_create(&self, name: &str, extra: &[(&str, &str)]) -> Run {
        let input = format!(
            r#"{{"session_id":"s","cwd":"{}","hook_event_name":"WorktreeCreate","name":"{name}"}}"#,
            self.main().display()
        );
        self.fw_stdin(&self.main(), &["hook", "create"], &input, extra)
    }

    fn hook_remove(&self, path: &Path) -> Run {
        let input = format!(
            r#"{{"session_id":"s","cwd":"{}","hook_event_name":"WorktreeRemove","worktree_path":"{}"}}"#,
            self.main().display(),
            path.display()
        );
        self.fw_stdin(&self.main(), &["hook", "remove"], &input, &[])
    }
}

/// Wait up to 30 seconds for `cond`.
#[track_caller]
fn wait_until(what: &str, cond: impl Fn() -> bool) {
    let start = std::time::Instant::now();
    while !cond() {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(30),
            "timed out waiting for {what}"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// Hold the pool's fill lock, so that the fills `add` starts exit at once.
struct HeldFillLock(#[allow(dead_code)] fs::File);

fn hold_fill_lock(pool: &Path) -> HeldFillLock {
    use std::os::unix::io::AsRawFd;
    let f = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(pool.join("fill.lock"))
        .unwrap();
    // SAFETY: a valid descriptor, unlocked when the file is closed.
    assert_eq!(
        unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );
    HeldFillLock(f)
}

/// The last non-empty line of `s`.
fn last_line(s: &str) -> &str {
    s.lines().rev().find(|l| !l.trim().is_empty()).unwrap_or("")
}

#[test]
fn the_pool_is_off_by_default() {
    let w = World::new();
    let main = w.main();
    let r = w.fw(&main, &["pool", "status"]);
    r.assert_ok();
    assert!(r.out().starts_with("pool   off"), "{}", r.out());
    let r = w.fw(&main, &["pool", "fill"]);
    r.assert_ok();
    assert!(r.out().contains("the pool is off"), "{}", r.out());
    let r = w.fw(&main, &["add", "../wt", "-b", "x"]);
    r.assert_ok();
    assert!(!r.out().contains("pool"), "{}", r.out());
}

#[test]
fn add_takes_a_spare_and_starts_a_refill() {
    let w = World::new();
    let main = w.main();
    // The post-checkout hook stays out of the way while spares are made.
    std::os::unix::fs::symlink(
        env!("CARGO_BIN_EXE_fast-worktree"),
        w.base.join("bin/fast-worktree"),
    )
    .unwrap();
    write_exe(
        &main.join(".git/hooks/post-checkout"),
        "#!/bin/sh\nfast-worktree check --post-checkout \"$@\" || true\n",
    );
    w.pool_size(1);
    let r = w.fw(&main, &["pool", "fill"]);
    r.assert_ok();
    assert!(r.out().contains("fill  done: 1 of 1 ready"), "{}", r.all());
    assert!(!r.all().contains("missing deps"), "{}", r.all());
    assert_eq!(w.count("ci "), 2, "{}", w.npm_log());
    let spare = w.spares().pop().unwrap();
    assert!(spare.join("app/node_modules/.package-lock.json").is_file());
    let list = w.git(&main, &["worktree", "list", "--porcelain"]);
    assert!(list.contains("locked fast-worktree pool"), "{list}");

    let r = w.fw(&main, &["pool", "status"]);
    r.assert_ok();
    assert!(r.out().contains("pool   1 of 1 ready"), "{}", r.out());
    assert!(r.out().contains("BEHIND origin/trunk"), "{}", r.out());
    assert!(r.out().contains("misses 0"), "{}", r.out());

    // The spare is moved into place; nothing is installed again.
    let r = w.fw(&main, &["add", "../wt", "-b", "feat"]);
    r.assert_ok();
    let wt = w.base.join("wt");
    assert!(
        r.out().contains("worktree from the pool in "),
        "{}",
        r.out()
    );
    assert!(r.out().contains("skip   app (up to date)"), "{}", r.out());
    assert!(!spare.exists());
    assert!(wt.join("app/node_modules/.package-lock.json").is_file());
    assert_eq!(w.git(&wt, &["branch", "--show-current"]).trim(), "feat");
    assert_eq!(
        w.git(&wt, &["rev-parse", "HEAD"]),
        w.git(&main, &["rev-parse", "origin/trunk"])
    );
    assert_eq!(
        w.git(&wt, &["rev-parse", "--abbrev-ref", "feat@{upstream}"])
            .trim(),
        "origin/trunk"
    );
    let list = w.git(&main, &["worktree", "list", "--porcelain"]);
    let entry = list
        .split("\n\n")
        .find(|e| e.contains(&format!("worktree {}", wt.display())))
        .unwrap_or_else(|| panic!("{list}"));
    assert!(!entry.contains("locked"), "{entry}");
    assert!(w
        .hook_log()
        .contains(&format!("post_add {}|{}", wt.display(), main.display())));
    assert!(!r.all().contains("missing deps"), "{}", r.all());
    status_is_clean(&w, &wt);

    // A refill started in the background.
    wait_until("the refill", || {
        fs::read_to_string(w.pool_dir().join("fill.log"))
            .is_ok_and(|l| l.contains("fill  done: 1 of 1 ready"))
    });
    let spare = w.spares().pop().unwrap();
    assert!(spare.join("lib/node_modules/.package-lock.json").is_file());
    if cfg!(target_os = "macos") {
        assert_eq!(w.count("ci "), 2, "cloned from the cache: {}", w.npm_log());
    }

    // `remove` refuses a spare; `pool clear` removes them.
    let r = w.fw(&main, &["remove", spare.to_str().unwrap()]);
    r.assert_fails();
    assert!(r.err().contains("worktree is locked"), "{}", r.err());
    assert!(r.err().contains("fast-worktree pool clear"), "{}", r.err());
    assert!(spare.is_dir());
    let r = w.fw(&main, &["pool", "clear"]);
    r.assert_ok();
    assert!(r.out().contains("removed 1 spare(s)"), "{}", r.out());
    assert!(w.spares().is_empty());
    assert!(!w
        .git(&main, &["worktree", "list"])
        .contains(&w.pool_dir().display().to_string()));
    // The cache commands do not take spares for entries.
    let r = w.fw(&main, &["cache", "ls"]);
    assert!(!r.out().contains("wt-"), "{}", r.out());
}

#[test]
fn two_adds_at_once_take_one_spare() {
    let w = World::new();
    let main = w.main();
    w.pool_size(1);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    let _lock = hold_fill_lock(&w.pool_dir());
    let start = |name: &str| {
        let mut c = Command::new(env!("CARGO_BIN_EXE_fast-worktree"));
        w.env(&mut c);
        c.args(["add", &format!("../{name}"), "-b", name])
            .current_dir(&main)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap()
    };
    let (a, b) = (start("a"), start("b"));
    let runs = [
        Run(a.wait_with_output().unwrap()),
        Run(b.wait_with_output().unwrap()),
    ];
    for r in &runs {
        r.assert_ok();
    }
    let pooled = runs
        .iter()
        .filter(|r| r.out().contains("worktree from the pool"))
        .count();
    let missed = runs
        .iter()
        .filter(|r| {
            r.out()
                .contains("note   pool: no spare ready, creating the worktree")
        })
        .count();
    assert_eq!(
        (pooled, missed),
        (1, 1),
        "{}\n---\n{}",
        runs[0].all(),
        runs[1].all()
    );
    for n in ["a", "b"] {
        let wt = w.base.join(n);
        assert!(wt.join("app/node_modules/.package-lock.json").is_file());
        assert_eq!(w.git(&wt, &["branch", "--show-current"]).trim(), n);
    }
    let r = w.fw(&main, &["pool", "status"]);
    assert!(r.out().contains("pool   0 of 1 ready"), "{}", r.out());
    assert!(r.out().contains("misses 1 "), "{}", r.out());
    assert!(r.out().contains("fill   running"), "{}", r.out());
}

#[test]
fn a_spare_behind_its_start_reinstalls_only_what_changed() {
    let w = World::new();
    let main = w.main();
    w.pool_size(1);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    let _lock = hold_fill_lock(&w.pool_dir());
    // Upstream moves on: lib's lockfile changes, and a file of app.
    let up = w.base.join("upstream");
    w.commit(
        &up,
        &[
            ("lib/package-lock.json", &lockfile_v("lib", "1.1.0")),
            ("app/src.txt", "new\n"),
        ],
        "move on",
    );
    let ci_before = w.count("ci ");
    // From a subdirectory: the path is relative to it.
    let r = w.fw(&main.join("app"), &["add", "../../wt", "-b", "x"]);
    r.assert_ok();
    let wt = w.base.join("wt");
    assert!(r.out().contains("worktree from the pool"), "{}", r.out());
    assert_eq!(
        w.git(&wt, &["rev-parse", "HEAD"]),
        w.git(&up, &["rev-parse", "HEAD"])
    );
    assert!(r.out().contains("skip   app (up to date)"), "{}", r.out());
    assert!(
        r.out()
            .contains("note   lib: lockfile or Node version changed, installing again"),
        "{}",
        r.out()
    );
    assert_eq!(
        fs::read_to_string(wt.join("lib/node_modules/.package-lock.json")).unwrap(),
        lockfile_v("lib", "1.1.0")
    );
    if cfg!(target_os = "macos") {
        assert!(r.out().contains("delta  lib from "), "{}", r.out());
        assert_eq!(w.count("ci "), ci_before);
    } else {
        assert!(r.out().contains("npm ci lib ("), "{}", r.out());
        assert_eq!(w.count("ci "), ci_before + 1);
    }
    // app's dependencies stayed, and its own postinstall ran again because
    // its files changed.
    assert!(
        w.npm_log()
            .contains(&format!("run postinstall {}", wt.join("app").display())),
        "{}",
        w.npm_log()
    );
    assert!(r.out().contains("rerun  app: postinstall"), "{}", r.out());
    status_is_clean(&w, &wt);
}

#[test]
fn hook_create_prints_the_worktree_path_last() {
    let w = World::new();
    let main = w.main();
    w.commit(
        &w.base.join("upstream"),
        &[
            (".gitignore", "node_modules/\n.env\n.claude/worktrees/\n"),
            (".worktreeinclude", ".env\n"),
        ],
        "include",
    );
    w.git(&main, &["pull", "-q"]);
    fs::write(main.join(".env"), "SECRET=1\n").unwrap();

    let r = w.hook_create("feat", &[("FAKE_NPM_SLEEP", "3")]);
    r.assert_ok();
    let path = PathBuf::from(last_line(&r.out()));
    assert_eq!(
        r.out().trim(),
        path.display().to_string(),
        "only the path on stdout"
    );
    assert!(path.is_absolute() && path.is_dir(), "{}", path.display());
    assert_eq!(path, main.join(".claude/worktrees/feat"));
    assert_eq!(path.canonicalize().unwrap(), path, "no symlink, no ..");
    assert!(r.err().contains("worktree added in "), "{}", r.err());
    assert_eq!(
        w.git(&path, &["branch", "--show-current"]).trim(),
        "worktree-feat"
    );
    assert_eq!(
        w.git(&path, &["rev-parse", "HEAD"]),
        w.git(&main, &["rev-parse", "origin/trunk"])
    );
    assert_eq!(fs::read_to_string(path.join(".env")).unwrap(), "SECRET=1\n");

    // npm ci was left to the background: `check` says so, `wait` waits.
    let r = w.fw(&path, &["check", "--quiet"]);
    r.assert_ok();
    assert!(
        r.out().contains("installing deps in the background"),
        "{}",
        r.out()
    );
    let r = w.fw(&main, &["wait", path.to_str().unwrap()]);
    r.assert_ok();
    assert!(r.out().contains("background install done"), "{}", r.out());
    assert!(path.join("app/node_modules/.package-lock.json").is_file());
    assert!(path.join("lib/node_modules/.package-lock.json").is_file());
    assert_eq!(w.fw(&path, &["check", "--quiet"]).out(), "");
    // The post_add hooks ran after the background install.
    assert!(w
        .hook_log()
        .contains(&format!("post_add {}|{}", path.display(), main.display())));
    status_is_clean(&w, &path);

    // The same name again: the existing worktree.
    let r = w.hook_create("feat", &[]);
    r.assert_ok();
    assert_eq!(last_line(&r.out()), path.display().to_string());

    // On macOS the next one clones everything and needs no background.
    let r = w.hook_create("second", &[]);
    r.assert_ok();
    let second = PathBuf::from(last_line(&r.out()));
    if cfg!(target_os = "macos") {
        assert!(r.err().contains("clone  app from "), "{}", r.err());
        assert!(!r.err().contains("later"), "{}", r.err());
        assert!(second.join("app/node_modules").is_dir());
    }
    w.fw(&second, &["wait"]).assert_ok();
    assert!(second.join("app/node_modules/.package-lock.json").is_file());

    // An invalid name or no repository fails.
    w.hook_create("../escape", &[]).assert_fails();
    let r = w.fw_stdin(
        &w.base,
        &["hook", "create"],
        &format!(r#"{{"cwd":"{}","name":"x"}}"#, w.base.display()),
        &[],
    );
    r.assert_fails();
    assert_eq!(r.out(), "");
}

#[test]
fn hook_create_succeeds_when_the_dependencies_fail() {
    let w = World::new();
    let r = w.hook_create("broken", &[("FAKE_NPM_FAIL", "1")]);
    r.assert_ok();
    let path = PathBuf::from(last_line(&r.out()));
    assert!(path.is_dir());
    let r = w.fw(&path, &["wait"]);
    r.assert_fails();
    assert!(r.out().contains("background install failed"), "{}", r.out());
    assert!(
        r.out().contains("npm ERR! simulated failure"),
        "{}",
        r.out()
    );
    // Nothing waits any more, and `install` can finish the job.
    let r = w.fw(&path, &["install"]);
    r.assert_ok();
    assert!(path.join("app/node_modules/.package-lock.json").is_file());

    // Only git failing fails the hook: a branch that is checked out
    // elsewhere cannot be checked out again.
    w.git(&w.main(), &["branch", "worktree-taken"]);
    w.git(
        &w.main(),
        &["worktree", "add", "-q", "../other", "worktree-taken"],
    );
    let r = w.hook_create("taken", &[]);
    r.assert_fails();
    assert_eq!(r.out(), "");
}

#[test]
fn hook_create_uses_a_spare() {
    let w = World::new();
    let main = w.main();
    w.pool_size(1);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    let _lock = hold_fill_lock(&w.pool_dir());
    let r = w.hook_create("pooled", &[]);
    r.assert_ok();
    let path = PathBuf::from(last_line(&r.out()));
    assert!(r.err().contains("worktree from the pool"), "{}", r.err());
    assert!(
        !r.err().contains("later"),
        "nothing to do later: {}",
        r.err()
    );
    assert_eq!(
        w.git(&path, &["branch", "--show-current"]).trim(),
        "worktree-pooled"
    );
    assert!(path.join("app/node_modules/.package-lock.json").is_file());
    assert!(w.spares().is_empty());
}

#[test]
fn hook_remove_deletes_changed_worktrees_and_keeps_unmerged_branches() {
    let w = World::new();
    let main = w.main();
    let r = w.hook_create("dirty", &[]);
    r.assert_ok();
    let dirty = PathBuf::from(last_line(&r.out()));
    w.fw(&dirty, &["wait"]).assert_ok();
    fs::write(dirty.join("notes.txt"), "unsaved\n").unwrap();
    fs::write(dirty.join("app/package.json"), "{}\n").unwrap();

    let r = w.hook_remove(&dirty);
    r.assert_ok();
    assert_eq!(r.out(), "");
    assert!(!dirty.exists());
    assert!(!w.git(&main, &["worktree", "list"]).contains("dirty"));
    assert!(r.err().contains("for at least 24 hours"), "{}", r.err());
    assert!(r.err().contains("to restore them: git -C "), "{}", r.err());
    // The changes are in the trash, kept; the branch had nothing of its own.
    let kept = fs::read_dir(w.cache.join("trash"))
        .unwrap()
        .flatten()
        .find(|e| e.file_name().to_string_lossy().starts_with("keep-"))
        .expect("a kept trash entry")
        .path();
    assert_eq!(
        fs::read_to_string(kept.join("notes.txt")).unwrap(),
        "unsaved\n"
    );
    assert!(
        r.err().contains("deleted branch worktree-dirty"),
        "{}",
        r.err()
    );
    assert!(!w
        .git_run(&main, &["rev-parse", "--verify", "worktree-dirty"], &[])
        .ok());
    assert!(w.hook_log().contains("pre_remove"), "{}", w.hook_log());

    // A commit that is on no other ref keeps its branch.
    let r = w.hook_create("work", &[]);
    let work = PathBuf::from(last_line(&r.out()));
    w.fw(&work, &["wait"]).assert_ok();
    w.commit(&work, &[("new.txt", "x")], "work");
    let r = w.hook_remove(&work);
    r.assert_ok();
    assert!(!work.exists());
    assert!(
        r.err().contains("kept branch worktree-work: commit "),
        "{}",
        r.err()
    );
    assert!(w
        .git_run(&main, &["rev-parse", "--verify", "worktree-work"], &[])
        .ok());
    // ...and the next `claude --worktree work` checks it out again.
    let r = w.hook_create("work", &[]);
    r.assert_ok();
    let again = PathBuf::from(last_line(&r.out()));
    assert!(again.join("new.txt").is_file());
    w.fw(&again, &["wait"]).assert_ok();

    // Already gone: fine. The main checkout, or a directory that is not a
    // worktree: refused, and nothing is deleted.
    w.hook_remove(&w.base.join("nowhere")).assert_ok();
    let r = w.hook_remove(&main);
    r.assert_fails();
    assert!(main.join(".git").exists());
    let plain = w.base.join("plain");
    fs::create_dir_all(&plain).unwrap();
    w.hook_remove(&plain).assert_fails();
    assert!(plain.is_dir());
}

#[test]
fn wait_and_print_config() {
    let w = World::new();
    let r = w.fw(&w.main(), &["wait"]);
    r.assert_ok();
    assert!(
        r.out().contains("nothing is being installed"),
        "{}",
        r.out()
    );
    let r = w.fw(&w.main(), &["hook", "print-config"]);
    r.assert_ok();
    let v: serde_json::Value = serde_json::from_str(&r.out()).unwrap();
    assert_eq!(
        v["hooks"]["WorktreeCreate"][0]["hooks"][0]["command"],
        "fast-worktree hook create"
    );
    assert_eq!(
        v["hooks"]["WorktreeRemove"][0]["hooks"][0]["command"],
        "fast-worktree hook remove"
    );
}

// ---- v0.2: hook remove and the pool, after review ----

impl World {
    /// The `keep-` entries of the trash.
    fn kept(&self) -> Vec<PathBuf> {
        let mut v: Vec<PathBuf> = fs::read_dir(self.cache.join("trash"))
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("keep-"))
            .map(|e| e.path())
            .collect();
        v.sort();
        v
    }

    /// A worktree made by `hook create`, with its background install done.
    fn hook_worktree(&self, name: &str) -> PathBuf {
        let r = self.hook_create(name, &[]);
        r.assert_ok();
        let path = PathBuf::from(last_line(&r.out()));
        self.fw(&path, &["wait"]).assert_ok();
        path
    }

    /// `ext`, a worktree on a volume that is not mounted right now: `git
    /// worktree prune` would drop it. Returns its path.
    fn unmounted_worktree(&self) -> PathBuf {
        fs::create_dir_all(self.base.join("vol")).unwrap();
        let ext = with_worktree(self, "../vol/ext");
        fs::rename(self.base.join("vol"), self.base.join("vol-unmounted")).unwrap();
        assert!(
            registered(self).contains("prunable"),
            "{}",
            registered(self)
        );
        ext
    }

    /// Run a command line the way a user would paste it.
    fn sh(&self, line: &str) {
        let mut c = Command::new("sh");
        self.env(&mut c);
        let out = c
            .args(["-c", line])
            .current_dir(&self.base)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{line}\n{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[track_caller]
fn still_registered(w: &World, ext: &Path) {
    let list = registered(w);
    assert!(
        list.contains(&format!("worktree {}\n", ext.display())),
        "{list}"
    );
}

/// What follows `prefix` on the line of `s` that starts with it.
#[track_caller]
fn after<'a>(s: &'a str, prefix: &str) -> &'a str {
    s.lines()
        .find_map(|l| l.strip_prefix(prefix))
        .unwrap_or_else(|| panic!("no line starting with {prefix:?} in:\n{s}"))
}

/// The `refs/fast-worktree/kept/...` named in `s`.
#[track_caller]
fn kept_ref(s: &str) -> String {
    let i = s
        .find("refs/fast-worktree/kept/")
        .unwrap_or_else(|| panic!("no kept ref in:\n{s}"));
    s[i..]
        .split(|c: char| c.is_whitespace() || "`),;".contains(c))
        .next()
        .unwrap()
        .to_string()
}

fn have_rsync() -> bool {
    Command::new("rsync")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
}

#[test]
fn hook_remove_keeps_untracked_files_whatever_the_status_config_says() {
    let w = World::new();
    let wt = w.hook_worktree("hidden");
    w.git(&wt, &["config", "status.showUntrackedFiles", "no"]);
    fs::write(wt.join("notes.txt"), "wip\n").unwrap();
    assert_eq!(w.git(&wt, &["status", "--porcelain"]), "");
    let r = w.hook_remove(&wt);
    r.assert_ok();
    assert!(!wt.exists());
    assert!(r.err().contains("for at least 24 hours"), "{}", r.err());
    let kept = w.kept();
    assert_eq!(kept.len(), 1, "{}", r.err());
    assert_eq!(
        fs::read_to_string(kept[0].join("notes.txt")).unwrap(),
        "wip\n"
    );
}

#[test]
fn hook_remove_keeps_a_detached_head_in_a_ref() {
    let w = World::new();
    let main = w.main();
    // Clean, detached, with a commit on no branch.
    let det = w.hook_worktree("det");
    w.git(&det, &["checkout", "-q", "--detach"]);
    w.commit(&det, &[("lonely.txt", "x")], "lonely");
    let sha = w.git(&det, &["rev-parse", "HEAD"]).trim().to_string();
    let r = w.hook_remove(&det);
    r.assert_ok();
    assert!(!det.exists());
    let name = kept_ref(&r.err());
    assert!(
        name.starts_with("refs/fast-worktree/kept/det-"),
        "{}",
        r.err()
    );
    assert_eq!(w.git(&main, &["rev-parse", &name]).trim(), sha);

    // Dirty and detached: kept, and the restore command uses the ref.
    let det2 = w.hook_worktree("det2");
    w.git(&det2, &["checkout", "-q", "--detach"]);
    w.commit(&det2, &[("lonely2.txt", "y")], "lonely2");
    let sha2 = w.git(&det2, &["rev-parse", "HEAD"]).trim().to_string();
    fs::write(det2.join("notes.txt"), "wip\n").unwrap();
    let r = w.hook_remove(&det2);
    r.assert_ok();
    let restore = after(&r.err(), "to restore them: ").to_string();
    let name2 = kept_ref(&restore);
    assert!(
        name2.starts_with("refs/fast-worktree/kept/det2-"),
        "{restore}"
    );
    assert_eq!(w.git(&main, &["rev-parse", &name2]).trim(), sha2);

    // Nothing else holds those commits: gc keeps them for the refs.
    w.git(&main, &["reflog", "expire", "--expire=now", "--all"]);
    w.git(&main, &["gc", "-q", "--prune=now"]);
    w.git(&main, &["cat-file", "-e", &sha]);
    w.git(&main, &["cat-file", "-e", &sha2]);
    if have_rsync() {
        w.sh(&restore);
        assert_eq!(w.git(&det2, &["rev-parse", "HEAD"]).trim(), sha2);
        assert_eq!(fs::read_to_string(det2.join("notes.txt")).unwrap(), "wip\n");
    }
}

#[test]
fn hook_remove_saves_the_git_directories_of_submodules() {
    let w = World::new();
    let sub_up = w.base.join("subup");
    fs::create_dir_all(&sub_up).unwrap();
    w.git(&sub_up, &["init", "-q", "-b", "trunk"]);
    w.commit(&sub_up, &[("s.txt", "s")], "s");
    let add_sub = |wt: &Path| {
        w.git(
            wt,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                "-q",
                &sub_up.to_string_lossy(),
                "sub",
            ],
        );
        w.git(wt, &["commit", "-qm", "add sub"]);
    };
    let wt = w.hook_worktree("subs");
    add_sub(&wt);
    // A commit in the submodule that is nowhere else, recorded in the
    // superproject: `status` is clean.
    w.commit(&wt.join("sub"), &[("mine.txt", "m")], "unpushed");
    let unpushed = w.git(&wt.join("sub"), &["rev-parse", "HEAD"]);
    w.git(&wt, &["commit", "-qam", "bump sub"]);
    assert_eq!(w.git(&wt, &["status", "--porcelain"]), "");

    let r = w.hook_remove(&wt);
    r.assert_ok();
    assert!(!wt.exists());
    assert!(r.err().contains("submodule"), "{}", r.err());
    // Its HEAD is in the main repository too, under the removal's group.
    let refs = w.git(
        &w.main(),
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname)",
            "refs/fast-worktree/",
        ],
    );
    assert!(
        refs.lines()
            .any(|l| l.starts_with("refs/fast-worktree/kept/subs-")
                && l.ends_with(&format!("/sub/sub {}", unpushed.trim()))),
        "{refs}"
    );
    let kept = w.kept();
    assert_eq!(kept.len(), 1, "{}", r.err());
    // The submodule's git directory went with it.
    assert!(kept[0].join("sub/.git").is_dir(), "{}", r.err());
    assert_eq!(
        w.git(&kept[0].join("sub"), &["rev-parse", "HEAD"]),
        unpushed
    );
    if have_rsync() {
        w.sh(after(&r.err(), "to restore them: "));
        assert_eq!(w.git(&wt.join("sub"), &["rev-parse", "HEAD"]), unpushed);
        assert!(w
            .git(&wt.join("sub"), &["log", "--oneline"])
            .contains("unpushed"));
        assert_eq!(w.git(&wt, &["status", "--porcelain"]), "");
    }

    // A submodule whose git directory has no working tree (deinit): it
    // cannot be carried along, so nothing is removed.
    let wt2 = w.hook_worktree("deinit");
    add_sub(&wt2);
    w.git(&wt2, &["submodule", "deinit", "-q", "-f", "sub"]);
    let r = w.hook_remove(&wt2);
    r.assert_fails();
    assert!(r.err().contains("nothing was removed"), "{}", r.err());
    assert!(
        !w.hook_log()
            .contains(&format!("pre_remove {}|", wt2.display())),
        "{}",
        w.hook_log()
    );
    assert!(wt2.join(".git").is_file());
    assert!(registered(&w).contains(&wt2.display().to_string()));
}

#[test]
fn hook_remove_unregisters_only_its_own_worktree() {
    let w = World::new();
    let ext = w.unmounted_worktree();
    let clean = w.hook_worktree("clean");
    w.hook_remove(&clean).assert_ok();
    assert!(!registered(&w).contains(&clean.display().to_string()));
    still_registered(&w, &ext);

    let dirty = w.hook_worktree("dirty");
    fs::write(dirty.join("notes.txt"), "x").unwrap();
    w.hook_remove(&dirty).assert_ok();
    assert!(!registered(&w).contains(&dirty.display().to_string()));
    still_registered(&w, &ext);

    // Already gone: only its own entry is dropped.
    let gone = w.hook_worktree("gone");
    fs::remove_dir_all(&gone).unwrap();
    let r = w.hook_remove(&gone);
    r.assert_ok();
    assert!(
        !registered(&w).contains(&gone.display().to_string()),
        "{}",
        r.err()
    );
    still_registered(&w, &ext);
}

#[test]
fn the_pool_unregisters_only_its_own_worktrees() {
    let w = World::new();
    let main = w.main();
    w.pool_size(1);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    let ext = w.unmounted_worktree();
    let r = w.fw(&main, &["pool", "clear"]);
    r.assert_ok();
    assert!(r.out().contains("removed 1 spare(s)"), "{}", r.out());
    assert!(!registered(&w).contains(&w.pool_dir().display().to_string()));
    still_registered(&w, &ext);

    // A spare that cannot be switched to the branch is thrown away.
    w.fw(&main, &["pool", "fill"]).assert_ok();
    let _lock = hold_fill_lock(&w.pool_dir());
    w.git(&main, &["branch", "worktree-taken"]);
    w.git(
        &main,
        &["worktree", "add", "-q", "../other", "worktree-taken"],
    );
    let r = w.hook_create("taken", &[]);
    r.assert_fails();
    assert!(r.err().contains("git switch failed"), "{}", r.err());
    still_registered(&w, &ext);
    let list = registered(&w);
    assert!(
        !list.contains(&main.join(".claude/worktrees/taken").display().to_string()),
        "{list}"
    );
}

#[test]
fn hook_remove_keeps_a_worktree_with_another_one_inside() {
    let w = World::new();
    let main = w.main();
    fs::write(main.join(".git/info/exclude"), ".claude/\n").unwrap();
    let outer = w.hook_worktree("outer");
    w.git(
        &outer,
        &[
            "worktree",
            "add",
            "-q",
            ".claude/worktrees/inner",
            "-b",
            "inner",
        ],
    );
    let inner = outer.join(".claude/worktrees/inner");
    fs::write(inner.join("inner-notes.txt"), "keep me\n").unwrap();
    assert_eq!(w.git(&outer, &["status", "--porcelain"]), "");

    let r = w.hook_remove(&outer);
    r.assert_ok();
    assert!(!outer.exists());
    assert!(
        r.err().contains(&inner.display().to_string()),
        "{}",
        r.err()
    );
    let kept = w.kept();
    assert_eq!(kept.len(), 1, "{}", r.err());
    let moved = kept[0].join(".claude/worktrees/inner");
    assert_eq!(
        fs::read_to_string(moved.join("inner-notes.txt")).unwrap(),
        "keep me\n"
    );
    // Still a worktree, registered where it is now.
    let moved = moved.canonicalize().unwrap();
    still_registered(&w, &moved);
    assert_eq!(w.git(&moved, &["branch", "--show-current"]).trim(), "inner");
}

#[test]
fn hook_remove_stops_the_background_install_first() {
    let w = World::new();
    let hold = w.base.join("hold-install");
    fs::write(&hold, "").unwrap();
    let r = w.hook_create(
        "race",
        &[
            ("FAKE_NPM_HOLD", hold.to_str().unwrap()),
            ("FAKE_NPM_ABS_WRITE", "1"),
        ],
    );
    r.assert_ok();
    let path = PathBuf::from(last_line(&r.out()));
    assert!(r.err().contains("later"), "{}", r.err());
    wait_until("npm ci to start", || w.count("ci ") == 2);
    w.hook_remove(&path).assert_ok();
    assert!(!path.exists());
    // Long after the install would have written into it.
    fs::remove_file(hold).unwrap();
    std::thread::sleep(std::time::Duration::from_secs(4));
    assert!(!path.exists(), "the background install brought it back");
    let r = w.hook_create("race", &[]);
    r.assert_ok();
    assert_eq!(last_line(&r.out()), path.display().to_string());
}

#[test]
fn fetches_never_wait_for_an_ssh_prompt() {
    let w = World::new();
    let main = w.main();
    let log = w.base.join("ssh.log");
    write_exe(
        &w.base.join("bin/ssh"),
        &format!(
            "#!/bin/sh\necho \"$* prompt=$GIT_TERMINAL_PROMPT\" >> '{}'\nexit 255\n",
            log.display()
        ),
    );
    w.git(
        &main,
        &["remote", "set-url", "origin", "ssh://example.invalid/x.git"],
    );
    let ssh_log = || fs::read_to_string(&log).unwrap_or_default();

    w.hook_create("one", &[]).assert_ok();
    let l = ssh_log();
    assert!(l.contains("-o BatchMode=yes"), "{l}");
    assert!(l.contains("prompt=0"), "{l}");

    // The user's own ssh command is kept, with BatchMode added.
    w.git(&main, &["config", "core.sshCommand", "ssh -F /dev/null"]);
    let _ = fs::remove_file(&log);
    w.hook_create("two", &[]).assert_ok();
    let l = ssh_log();
    assert!(l.contains("-F /dev/null"), "{l}");
    assert!(l.contains("-o BatchMode=yes"), "{l}");

    let _ = fs::remove_file(&log);
    w.pool_size(1);
    let r = w.fw_with(
        &main,
        &["pool", "fill"],
        &[("GIT_SSH_COMMAND", "ssh -p 2222")],
    );
    r.assert_ok();
    let l = ssh_log();
    assert!(l.contains("-p 2222"), "{l}");
    assert!(!l.contains("-F /dev/null"), "the environment wins: {l}");
    assert!(l.contains("-o BatchMode=yes"), "{l}");
    assert!(l.contains("prompt=0"), "{l}");
}

#[test]
fn add_stops_a_fetch_that_hangs_and_starts_from_origin_as_last_fetched() {
    let w = World::new();
    let main = w.main();
    let log = w.base.join("ssh.log");
    // An ssh that never answers (for longer than the test waits).
    write_exe(
        &w.base.join("bin/ssh"),
        &format!(
            "#!/bin/sh\necho \"$* prompt=$GIT_TERMINAL_PROMPT\" >> '{}'\nsleep 20\nexit 255\n",
            log.display()
        ),
    );
    w.git(
        &main,
        &["remote", "set-url", "origin", "ssh://example.invalid/x.git"],
    );
    let start = std::time::Instant::now();
    let r = w.fw(&main, &["add", "../wt", "-b", "x", "--fetch-timeout", "1"]);
    r.assert_ok();
    assert!(
        start.elapsed() < std::time::Duration::from_secs(15),
        "waited for the fetch: {:?}",
        start.elapsed()
    );
    assert!(
        r.err()
            .contains("took longer than 1s; starting from origin/trunk as last fetched"),
        "{}",
        r.err()
    );
    let l = fs::read_to_string(&log).unwrap_or_default();
    assert!(l.contains("-o BatchMode=yes"), "{l}");
    assert!(l.contains("prompt=0"), "{l}");
    assert_eq!(
        w.git(&w.base.join("wt"), &["rev-parse", "HEAD"]),
        w.git(&main, &["rev-parse", "origin/trunk"])
    );

    // Nothing fetched before either: nothing to start from.
    w.git(&main, &["update-ref", "-d", "refs/remotes/origin/trunk"]);
    let r = w.fw(&main, &["add", "../wt2", "-b", "y", "--fetch-timeout", "1"]);
    r.assert_fails();
    assert!(
        r.err()
            .contains("and there is no origin/trunk to start from"),
        "{}",
        r.err()
    );
    assert!(!w.base.join("wt2").exists());
}

#[test]
fn a_spare_is_checked_for_absolute_symlinks_and_its_scripts_run_again_after_the_move() {
    let w = World::new();
    let main = w.main();
    w.pool_size(1);
    let r = w.fw_with(&main, &["pool", "fill"], &[("FAKE_NPM_ABS_LINK", "1")]);
    r.assert_ok();
    assert!(r.out().contains("absolute symlink"), "{}", r.out());
    let spare = w.spares().pop().unwrap();
    assert!(spare
        .join("app/node_modules/dep/abs")
        .symlink_metadata()
        .is_err());
    let lock = hold_fill_lock(&w.pool_dir());
    let r = w.fw(&main, &["add", "../wt", "-b", "feat"]);
    r.assert_ok();
    let wt = w.base.join("wt");
    assert!(r.out().contains("worktree from the pool"), "{}", r.out());
    assert!(wt.join("app/node_modules/.package-lock.json").is_file());
    assert!(
        wt.join("app/node_modules/dep/abs")
            .symlink_metadata()
            .is_err(),
        "a link into where the spare was made"
    );
    drop(lock);

    // Nothing changed since the spare was made: app's own postinstall
    // runs again anyway, in the worktree where it now is.
    let w = World::new();
    let main = w.main();
    w.pool_size(1);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    let _lock = hold_fill_lock(&w.pool_dir());
    let r = w.fw(&main, &["add", "../wt", "-b", "feat"]);
    r.assert_ok();
    let wt = w.base.join("wt");
    assert!(r.out().contains("skip   app (up to date)"), "{}", r.out());
    assert!(
        w.npm_log()
            .contains(&format!("run postinstall {}", wt.join("app").display())),
        "{}",
        w.npm_log()
    );
}

/// `flutter pub get` that, like the real one, writes the project's absolute
/// path into generated files, and leaves them alone when they are there.
const FAKE_FLUTTER_GEN: &str = r#"#!/bin/sh
P=$(pwd -P)
echo "$(basename "$0") $* $P" >> "$FAKE_PUB_LOG"
mkdir -p .dart_tool ios/Flutter linux/flutter/ephemeral
echo '{}' > .dart_tool/package_config.json
[ -f ios/Flutter/Generated.xcconfig ] || printf 'FLUTTER_ROOT=/sdk\nFLUTTER_APPLICATION_PATH=%s\n' "$P" > ios/Flutter/Generated.xcconfig
[ -f ios/Flutter/flutter_export_environment.sh ] || { printf '#!/bin/sh\nexport "FLUTTER_APPLICATION_PATH=%s"\n' "$P" > ios/Flutter/flutter_export_environment.sh; chmod +x ios/Flutter/flutter_export_environment.sh; }
[ -f linux/flutter/ephemeral/flutter_native_integration.env ] || printf 'PROJECT=%s\n' "$P" > linux/flutter/ephemeral/flutter_native_integration.env
[ -f .flutter-plugins-dependencies ] || printf '{"root":"%s/","plugins":[]}' "$P" > .flutter-plugins-dependencies
[ -f .dart_tool/blob.bin ] || printf 'bin\000%s' "$P" > .dart_tool/blob.bin
"#;

#[test]
fn a_flutter_spare_has_the_paths_in_its_generated_files_rewritten_after_the_move() {
    let w = World::new();
    let main = w.main();
    let up = w.base.join("upstream");
    w.commit(
        &up,
        &[
            (
                ".gitignore",
                "node_modules/\n.dart_tool/\n.flutter-plugins*\n\
                 **/ios/Flutter/Generated.xcconfig\n**/ios/Flutter/flutter_export_environment.sh\n\
                 **/linux/flutter/ephemeral/\n",
            ),
            (
                "mobile/pubspec.yaml",
                "name: mobile\ndependencies:\n  flutter:\n    sdk: flutter\n",
            ),
            ("mobile/pubspec.lock", "packages: {}\n"),
            (
                "mobile/ios/Flutter/Debug.xcconfig",
                "#include \"Generated.xcconfig\"\n",
            ),
        ],
        "mobile",
    );
    w.git(&main, &["pull", "-q"]);
    write_exe(&w.base.join("flutter-bin/flutter"), FAKE_FLUTTER_GEN);
    let path = w.path_with(&["flutter-bin"]);
    w.pool_size(1);
    w.fw_with(&main, &["pool", "fill"], &[("PATH", &path)])
        .assert_ok();
    let spare = w.spares().pop().unwrap();
    let made = fs::read_to_string(spare.join("mobile/ios/Flutter/Generated.xcconfig")).unwrap();
    assert!(made.contains("/pool/.new-wt-"), "{made}");
    let _lock = hold_fill_lock(&w.pool_dir());
    let pub_calls = fs::read_to_string(w.base.join("pub.log")).unwrap();
    let r = w.fw_with(&main, &["add", "../wt", "-b", "feat"], &[("PATH", &path)]);
    r.assert_ok();
    assert!(r.out().contains("worktree from the pool"), "{}", r.out());
    let mobile = w.base.join("wt/mobile");
    for f in [
        "ios/Flutter/Generated.xcconfig",
        "ios/Flutter/flutter_export_environment.sh",
        "linux/flutter/ephemeral/flutter_native_integration.env",
        ".flutter-plugins-dependencies",
    ] {
        let text = fs::read_to_string(mobile.join(f)).unwrap();
        assert!(text.contains(&mobile.display().to_string()), "{f}: {text}");
        assert!(!text.contains("/pool/"), "{f}: {text}");
    }
    assert!(
        fs::metadata(mobile.join("ios/Flutter/flutter_export_environment.sh"))
            .unwrap()
            .permissions()
            .mode()
            & 0o100
            != 0
    );
    // A binary file is left as it is.
    let blob = fs::read(mobile.join(".dart_tool/blob.bin")).unwrap();
    assert!(String::from_utf8_lossy(&blob).contains("/pool/.new-wt-"));
    // `pub get` does not run again: it would not rewrite them.
    assert_eq!(
        fs::read_to_string(w.base.join("pub.log")).unwrap(),
        pub_calls
    );
    assert!(r.out().contains("paths  mobile: "), "{}", r.out());
    status_is_clean(&w, &w.base.join("wt"));
}

#[test]
fn hook_remove_refuses_a_worktree_the_user_locked() {
    let w = World::new();
    let main = w.main();
    let wt = w.hook_worktree("mine");
    w.git(
        &main,
        &[
            "worktree",
            "lock",
            "--reason",
            "on a trip",
            &wt.to_string_lossy(),
        ],
    );
    let r = w.hook_remove(&wt);
    r.assert_fails();
    assert!(r.err().contains("on a trip"), "{}", r.err());
    assert!(wt.join(".git").is_file());
    assert!(!w.hook_log().contains("pre_remove"), "{}", w.hook_log());
    assert!(registered(&w).contains("locked on a trip"));

    // Locked by the pool (a spare that was not unlocked): removed.
    let pooled = w.hook_worktree("pooled");
    w.git(
        &main,
        &[
            "worktree",
            "lock",
            "--reason",
            "fast-worktree pool",
            &pooled.to_string_lossy(),
        ],
    );
    w.hook_remove(&pooled).assert_ok();
    assert!(!pooled.exists());
    assert!(!registered(&w).contains(&pooled.display().to_string()));
}

#[test]
fn hook_remove_checks_that_the_worktree_can_be_moved_before_the_hooks() {
    // SAFETY: no arguments.
    if unsafe { libc::geteuid() } == 0 {
        return; // root can rename anywhere
    }
    let w = World::new();
    let wt = w.hook_worktree("stuck");
    let parent = wt.parent().unwrap().to_path_buf();
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o555)).unwrap();
    let r = w.hook_remove(&wt);
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o755)).unwrap();
    r.assert_fails();
    assert!(r.err().contains("nothing was removed"), "{}", r.err());
    assert!(!w.hook_log().contains("pre_remove"), "{}", w.hook_log());
    assert!(wt.join(".git").is_file());
}

#[test]
fn check_exits_0_when_its_stdout_is_closed_during_a_background_install() {
    let w = World::new();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    fs::write(
        w.main().join(".git/fast-worktree-installing"),
        format!("{now} {}\n", std::process::id()),
    )
    .unwrap();
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let mut c = Command::new(env!("CARGO_BIN_EXE_fast-worktree"));
    w.env(&mut c);
    let out = c
        .arg("check")
        .current_dir(w.main())
        .stdout(writer)
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap()
        .wait_with_output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn remove_stops_the_background_install_first() {
    let w = World::new();
    let main = w.main();
    let hold = w.base.join("hold-install");
    fs::write(&hold, "").unwrap();
    let r = w.hook_create(
        "race",
        &[
            ("FAKE_NPM_HOLD", hold.to_str().unwrap()),
            ("FAKE_NPM_ABS_WRITE", "1"),
        ],
    );
    r.assert_ok();
    let path = PathBuf::from(last_line(&r.out()));
    wait_until("npm ci to start", || w.count("ci ") == 2);
    let r = w.fw(&main, &["remove", &path.to_string_lossy()]);
    r.assert_ok();
    assert!(
        r.err().contains("stopped the background install"),
        "{}",
        r.err()
    );
    assert!(!path.exists());
    fs::remove_file(hold).unwrap();
    std::thread::sleep(std::time::Duration::from_secs(4));
    assert!(!path.exists(), "the background install brought it back");
    let r = w.hook_create("race", &[]);
    r.assert_ok();
    assert_eq!(last_line(&r.out()), path.display().to_string());
}

/// A worktree whose `<admin>/gitdir` is relative to the admin directory,
/// as git 2.48 and later write it with `worktree.useRelativePaths`.
#[test]
fn remove_finds_the_entry_of_a_worktree_with_relative_paths() {
    let w = World::new();
    let main = w.main();
    w.git(
        &main,
        &[
            "-c",
            "worktree.useRelativePaths=true",
            "worktree",
            "add",
            "-q",
            "../rel",
            "-b",
            "rel",
        ],
    );
    let rel = w.base.join("rel");
    let gitdir = main.join(".git/worktrees/rel/gitdir");
    let text = fs::read_to_string(&gitdir).unwrap();
    if Path::new(text.trim()).is_absolute() {
        // A git that ignores the setting: write what a newer one would.
        fs::write(&gitdir, "../../../../rel/.git\n").unwrap();
    }
    let r = w.fw(&main, &["remove", &rel.to_string_lossy()]);
    r.assert_ok();
    assert!(!rel.exists());
    assert!(!main.join(".git/worktrees/rel").exists());
}

#[test]
fn install_leaves_the_node_modules_of_another_package_manager_alone() {
    let w = World::new();
    let main = w.main();
    fs::create_dir_all(main.join("app/node_modules")).unwrap();
    fs::write(main.join("app/node_modules/.yarn-integrity"), "{}").unwrap();
    fs::create_dir_all(main.join("lib/node_modules")).unwrap();
    fs::write(main.join("lib/node_modules/.modules.yaml"), "x: 1\n").unwrap();
    for args in [&["install"][..], &["install", "--changed"][..]] {
        let r = w.fw(&main, args);
        r.assert_ok();
        assert!(
            r.out()
                .contains("note   app: node_modules was installed by yarn"),
            "{}",
            r.out()
        );
        assert!(
            r.out()
                .contains("note   lib: node_modules was installed by pnpm"),
            "{}",
            r.out()
        );
        assert_eq!(w.count("ci "), 0, "{}", w.npm_log());
        assert!(main.join("app/node_modules/.yarn-integrity").is_file());
        assert!(main.join("lib/node_modules/.modules.yaml").is_file());
    }
}

/// A submodule whose git directory is inside it (cloned and added, or
/// left so by an earlier `hook remove`): the worktree is kept, and the
/// submodule's HEAD is kept in a ref of the main repository.
#[test]
fn hook_remove_keeps_a_submodule_with_its_git_directory_inside() {
    let w = World::new();
    let main = w.main();
    let sub_up = w.base.join("subup");
    fs::create_dir_all(&sub_up).unwrap();
    w.git(&sub_up, &["init", "-q", "-b", "trunk"]);
    w.commit(&sub_up, &[("s.txt", "s")], "s");
    let wt = w.hook_worktree("emb");
    w.git(&wt, &["clone", "-q", &sub_up.to_string_lossy(), "sub"]);
    w.commit(&wt.join("sub"), &[("mine.txt", "m")], "unpushed");
    let unpushed = w.git(&wt.join("sub"), &["rev-parse", "HEAD"]);
    let unpushed = unpushed.trim();
    w.git(&wt, &["add", "sub"]);
    w.git(&wt, &["commit", "-qm", "embedded"]);
    assert!(wt.join("sub/.git").is_dir());
    assert_eq!(w.git(&wt, &["status", "--porcelain"]), "");

    let r = w.hook_remove(&wt);
    r.assert_ok();
    assert!(!wt.exists());
    let kept = w.kept();
    assert_eq!(kept.len(), 1, "{}", r.err());
    assert!(kept[0].join("sub/.git").is_dir());
    let refs = w.git(
        &main,
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname)",
            "refs/fast-worktree/",
        ],
    );
    let sub_ref = refs
        .lines()
        .find(|l| l.contains("/sub/sub "))
        .unwrap_or_else(|| panic!("no submodule ref in:\n{refs}\n{}", r.err()));
    assert!(
        sub_ref.starts_with("refs/fast-worktree/kept/emb-"),
        "{refs}"
    );
    assert!(sub_ref.ends_with(unpushed), "{refs}");
    assert!(r.err().contains("/sub/sub"), "{}", r.err());
    // The commit is in the main repository now, and gc keeps it.
    fs::remove_dir_all(&sub_up).unwrap();
    w.git(&main, &["reflog", "expire", "--expire=now", "--all"]);
    w.git(&main, &["gc", "-q", "--prune=now"]);
    w.git(&main, &["cat-file", "-e", unpushed]);
}

#[test]
fn hook_remove_keeps_no_ref_for_a_head_on_a_branch_that_stays() {
    let w = World::new();
    let main = w.main();
    let wt = w.hook_worktree("mine");
    w.commit(&wt, &[("new.txt", "x")], "own commit");
    fs::write(wt.join("notes.txt"), "wip\n").unwrap();
    let r = w.hook_remove(&wt);
    r.assert_ok();
    assert!(r.err().contains("kept branch worktree-mine"), "{}", r.err());
    assert!(!r.err().contains("refs/fast-worktree/"), "{}", r.err());
    assert_eq!(w.git(&main, &["for-each-ref", "refs/fast-worktree/"]), "");
    let restore = after(&r.err(), "to restore them: ").to_string();
    assert!(restore.contains(" worktree-mine && rsync"), "{restore}");
}

#[test]
fn hook_remove_keeps_the_detached_head_of_a_worktree_inside() {
    let w = World::new();
    let main = w.main();
    fs::write(main.join(".git/info/exclude"), ".claude/\n").unwrap();
    let outer = w.hook_worktree("outer");
    w.git(
        &outer,
        &[
            "worktree",
            "add",
            "-q",
            "--detach",
            ".claude/worktrees/inner",
        ],
    );
    let inner = outer.join(".claude/worktrees/inner");
    w.commit(&inner, &[("lonely.txt", "x")], "lonely");
    let sha = w.git(&inner, &["rev-parse", "HEAD"]);
    let r = w.hook_remove(&outer);
    r.assert_ok();
    let refs = w.git(
        &main,
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname)",
            "refs/fast-worktree/",
        ],
    );
    let line = refs
        .lines()
        .find(|l| l.starts_with("refs/fast-worktree/kept/inner-"))
        .unwrap_or_else(|| panic!("no ref for the inner worktree:\n{refs}\n{}", r.err()));
    assert!(line.ends_with(sha.trim()), "{refs}");
}

#[test]
fn kept_ls_and_prune() {
    let w = World::new();
    let main = w.main();
    let head = w.git(&main, &["rev-parse", "HEAD"]);
    let head = head.trim();
    let now = w.git(
        &main,
        &[
            "log",
            "-1",
            "--format=%cd",
            "--date=format-local:%Y%m%d-%H%M%S",
        ],
    );
    let fresh = format!("refs/fast-worktree/kept/new-1-{}/head", now.trim());
    for r in [
        "refs/fast-worktree/kept/old-20200101-000000/head",
        "refs/fast-worktree/kept/old-20200101-000000/sub/a/b",
        "refs/fast-worktree/kept/flat-20200102-030405-2",
        fresh.as_str(),
    ] {
        w.git(&main, &["update-ref", r, head]);
    }
    let r = w.fw(&main, &["kept", "ls"]);
    r.assert_ok();
    for want in [
        "old-20200101-000000/sub/a/b",
        "flat-20200102-030405-2",
        "new-1-",
        "2020-01-02",
    ] {
        assert!(r.out().contains(want), "{want}: {}", r.out());
    }
    let r = w.fw(&main, &["kept", "prune"]);
    r.assert_ok();
    assert_eq!(
        w.git(
            &main,
            &["for-each-ref", "--format=%(refname)", "refs/fast-worktree/"]
        ),
        format!("{fresh}\n"),
        "{}",
        r.out()
    );
    assert!(r.out().contains("pruned 3 refs"), "{}", r.out());
    w.fw(&main, &["kept", "prune", "--older-than", "0"])
        .assert_ok();
    assert_eq!(w.git(&main, &["for-each-ref", "refs/fast-worktree/"]), "");
}

fn is_root() -> bool {
    Command::new("id")
        .arg("-u")
        .output()
        .is_ok_and(|o| String::from_utf8_lossy(&o.stdout).trim() == "0")
}

#[test]
fn hook_remove_puts_the_submodules_back_when_one_cannot_be_moved() {
    if is_root() {
        return; // a read-only directory does not stop root
    }
    let w = World::new();
    let main = w.main();
    let sub_up = w.base.join("subup");
    fs::create_dir_all(&sub_up).unwrap();
    w.git(&sub_up, &["init", "-q", "-b", "trunk"]);
    w.commit(&sub_up, &[("s.txt", "s")], "s");
    let wt = w.hook_worktree("two");
    for name in ["sub", "sub2"] {
        w.git(
            &wt,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                "-q",
                &sub_up.to_string_lossy(),
                name,
            ],
        );
    }
    w.git(&wt, &["commit", "-qm", "two subs"]);
    let admin = main.join(".git/worktrees/two");
    // The second one cannot be moved: its `.git` file cannot be replaced.
    let ro = |mode| fs::set_permissions(wt.join("sub2"), fs::Permissions::from_mode(mode));
    ro(0o555).unwrap();
    let r = w.hook_remove(&wt);
    ro(0o755).unwrap();
    r.assert_fails();
    assert!(r.err().contains("still registered"), "{}", r.err());
    for name in ["sub", "sub2"] {
        assert!(wt.join(name).join(".git").is_file(), "{name}: {}", r.err());
        assert!(
            admin.join("modules").join(name).join("HEAD").is_file(),
            "{name}"
        );
        assert_eq!(w.git(&wt.join(name), &["status", "--porcelain"]), "");
    }
    // Once it can be, it is.
    w.hook_remove(&wt).assert_ok();
    assert!(!wt.exists());
}

#[test]
fn the_projects_own_lifecycle_runs_one_at_a_time() {
    let w = World::new();
    let busy = w.base.join("busy");
    // Both projects install at once; their `npm ci` (which runs their own
    // lifecycle) must not.
    let r = w.fw_with(
        &w.main(),
        &["add", "../wt", "-b", "feat"],
        &[("FAKE_NPM_EXCLUSIVE", busy.to_str().unwrap())],
    );
    r.assert_ok();
    assert_eq!(w.count("ci "), 2, "{}", w.npm_log());
}

#[test]
fn a_lifecycle_script_that_finds_the_git_config_locked_is_run_again() {
    let w = World::new();
    let main = w.main();
    w.pool_size(1);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    let _lock = hold_fill_lock(&w.pool_dir());
    let once = w.base.join("locked-once");
    let r = w.fw_with(
        &main,
        &["add", "../wt", "-b", "feat"],
        &[("FAKE_NPM_RUN_LOCKED_ONCE", once.to_str().unwrap())],
    );
    r.assert_ok();
    assert!(once.exists(), "{}", w.npm_log());
    assert!(r.out().contains("rerun  app: postinstall"), "{}", r.all());
    let app = w.base.join("wt/app");
    let runs = w
        .npm_log()
        .lines()
        .filter(|l| *l == format!("run postinstall {}", app.display()))
        .count();
    assert_eq!(runs, 2, "{}", w.npm_log());
}

/// A `post_add` hook that waits a little, then copies the pool's fill log
/// to `$SNAP_DIR/<worktree name>`: what a refill wrote while `add` ran.
const SNAPSHOT_FILL_LOG: &str = r#"
[[post_add]]
run = 'sleep 1; find "$FAST_WORKTREE_CACHE" -name fill.log -exec cat {} + > "$SNAP_DIR/$(basename "$FAST_WORKTREE_PATH")" 2>/dev/null; true'
"#;

#[test]
fn the_refill_starts_when_the_add_is_done() {
    let w = World::new();
    let main = w.main();
    w.commit(
        &w.base.join("upstream"),
        &[(".fast-worktree.toml", SNAPSHOT_FILL_LOG)],
        "hooks",
    );
    w.git(&main, &["pull", "-q"]);
    let snaps = w.base.join("snaps");
    fs::create_dir_all(&snaps).unwrap();
    let env = [("SNAP_DIR", snaps.to_str().unwrap())];
    w.pool_size(1);
    let fill_log = || fs::read_to_string(w.pool_dir().join("fill.log")).unwrap_or_default();

    // No spare ready: the refill still starts, after the add.
    let r = w.fw_with(&main, &["add", "../miss", "-b", "miss"], &env);
    r.assert_ok();
    assert!(r.out().contains("no spare ready"), "{}", r.out());
    assert_eq!(fs::read_to_string(snaps.join("miss")).unwrap(), "");
    wait_until("the refill", || {
        fill_log().contains("fill  done: 1 of 1 ready")
    });

    // A spare taken.
    let before = fill_log();
    let r = w.fw_with(&main, &["add", "../hit", "-b", "hit"], &env);
    r.assert_ok();
    assert!(r.out().contains("worktree from the pool"), "{}", r.out());
    assert_eq!(fs::read_to_string(snaps.join("hit")).unwrap(), before);
    wait_until("the second refill", || {
        fill_log().matches("fill  done: 1 of 1 ready").count() == 2
    });
}

#[test]
fn the_refill_waits_for_the_background_install_of_hook_create() {
    let w = World::new();
    w.pool_size(1);
    let r = w.hook_create("bg", &[("FAKE_NPM_SLEEP", "2")]);
    r.assert_ok();
    assert!(r.err().contains("later"), "{}", r.err());
    let path = PathBuf::from(last_line(&r.out()));
    let marker = w.main().join(".git/worktrees/bg/fast-worktree-installing");
    let fill_log = || fs::read_to_string(w.pool_dir().join("fill.log")).unwrap_or_default();
    wait_until("the refill to wait", || {
        fill_log().contains("waiting for the background install")
    });
    assert!(marker.exists());
    assert!(!fill_log().contains("fill  started"), "{}", fill_log());
    w.fw(&path, &["wait"]).assert_ok();
    wait_until("the refill", || {
        fill_log().contains("fill  done: 1 of 1 ready")
    });
}

#[test]
fn a_spare_is_made_without_the_repositorys_hooks_which_run_where_it_is_taken() {
    let w = World::new();
    let main = w.main();
    // A hook with a side effect, such as reserving something for the
    // worktree it runs in: here it records where it ran.
    write_exe(
        &w.base.join("githooks/post-checkout"),
        "#!/bin/sh\n[ -z \"$CHECKOUT_LOG\" ] || pwd -P >> \"$CHECKOUT_LOG\"\n",
    );
    w.git(
        &main,
        &[
            "config",
            "core.hooksPath",
            w.base.join("githooks").to_str().unwrap(),
        ],
    );
    let log = w.base.join("checkout.log");
    let env = [("CHECKOUT_LOG", log.to_str().unwrap())];
    w.pool_size(1);
    w.fw_with(&main, &["pool", "fill"], &env).assert_ok();
    assert_eq!(fs::read_to_string(&log).unwrap_or_default(), "");
    let _lock = hold_fill_lock(&w.pool_dir());
    let r = w.fw_with(&main, &["add", "../wt", "-b", "feat"], &env);
    r.assert_ok();
    assert!(r.out().contains("worktree from the pool"), "{}", r.out());
    assert_eq!(
        fs::read_to_string(&log).unwrap(),
        format!("{}\n", w.base.join("wt").display())
    );
}

/// Whether `git --version` output is at least `major.minor`.
fn git_at_least(version: &str, major: u32, minor: u32) -> bool {
    let mut nums = version
        .split_whitespace()
        .nth(2)
        .unwrap_or("")
        .split('.')
        .map(|n| n.parse::<u32>().unwrap_or(0));
    let v = (nums.next().unwrap_or(0), nums.next().unwrap_or(0));
    v >= (major, minor)
}

#[test]
fn git_versions_compare() {
    assert!(git_at_least("git version 2.56.0\n", 2, 48));
    assert!(git_at_least("git version 2.48.1 (Apple Git-1)", 2, 48));
    assert!(!git_at_least("git version 2.45.0", 2, 48));
    assert!(!git_at_least("git version 2.39.5 (Apple Git-154)", 2, 48));
}

/// A prerequisite that the test host lacks. With `BELT_REQUIRE_FAST_WORKTREE=1`
/// (the CI, which installs them) that is a failure, otherwise the test skips.
fn prerequisite_missing(what: &str) {
    assert_ne!(
        std::env::var("BELT_REQUIRE_FAST_WORKTREE").as_deref(),
        Ok("1"),
        "BELT_REQUIRE_FAST_WORKTREE=1 and {what}"
    );
    eprintln!("skipped: {what}");
}

#[test]
fn everything_works_with_relative_worktree_paths() {
    let w = World::new();
    let main = w.main();
    let version = w.git(&main, &["--version"]);
    if !git_at_least(&version, 2, 48) {
        prerequisite_missing(&format!(
            "{} has no worktree.useRelativePaths",
            version.trim()
        ));
        return;
    }
    w.git(&main, &["config", "worktree.useRelativePaths", "true"]);
    let relative = |wt: &Path| {
        let dot = fs::read_to_string(wt.join(".git")).unwrap();
        let gitdir = dot.trim().strip_prefix("gitdir: ").unwrap();
        assert!(Path::new(gitdir).is_relative(), "{}: {dot}", wt.display());
        let back = fs::read_to_string(wt.join(gitdir).join("gitdir")).unwrap();
        assert!(
            Path::new(back.trim()).is_relative(),
            "{}: {back}",
            wt.display()
        );
    };

    w.fw(&main, &["add", "../plain", "-b", "plain"]).assert_ok();
    let plain = w.base.join("plain");
    relative(&plain);
    w.fw(&main, &["remove", plain.to_str().unwrap()])
        .assert_ok();
    assert!(!plain.exists());

    let r = w.hook_create("h", &[]);
    r.assert_ok();
    let h = PathBuf::from(last_line(&r.out()));
    relative(&h);
    w.fw(&h, &["wait"]).assert_ok();
    w.hook_remove(&h).assert_ok();
    assert!(!h.exists());

    w.pool_size(2);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    for s in w.spares() {
        relative(&s);
    }
    let _lock = hold_fill_lock(&w.pool_dir());
    let r = w.fw(&main, &["add", "../pooled", "-b", "pooled"]);
    r.assert_ok();
    assert!(r.out().contains("worktree from the pool"), "{}", r.out());
    let pooled = w.base.join("pooled");
    relative(&pooled);
    status_is_clean(&w, &pooled);
    w.fw(&main, &["remove", pooled.to_str().unwrap()])
        .assert_ok();
    let r = w.fw(&main, &["pool", "clear"]);
    r.assert_ok();
    assert!(r.out().contains("removed 1 spare(s)"), "{}", r.out());
    let list = w.git(&main, &["worktree", "list", "--porcelain"]);
    assert_eq!(list.matches("worktree ").count(), 1, "{list}");
    assert_eq!(w.git(&main, &["worktree", "prune", "-n", "-v"]), "");
}

// ---- after 0.2.0 ----

impl World {
    /// Run fast-worktree on a pseudo-terminal (`script`), where git shows
    /// its progress. `None` when `script` is not there. stdout and stderr
    /// both come back on stdout.
    fn fw_on_tty(&self, dir: &Path, args: &[&str], extra: &[(&str, &str)]) -> Option<Run> {
        let bin = env!("CARGO_BIN_EXE_fast-worktree");
        let mut c = Command::new("script");
        if cfg!(target_os = "macos") {
            c.args(["-q", "/dev/null", bin]).args(args);
        } else {
            let line: Vec<String> = std::iter::once(bin)
                .chain(args.iter().copied())
                .map(|a| format!("'{a}'"))
                .collect();
            c.args(["-qec", &line.join(" "), "/dev/null"]);
        }
        self.env(&mut c);
        for (k, v) in extra {
            c.env(k, v);
        }
        c.current_dir(dir).output().ok().map(Run)
    }
}

#[test]
fn add_shows_no_git_progress_on_a_terminal() {
    let w = World::new();
    let main = w.main();
    // Progress at once, however short the checkout.
    let now = [("GIT_PROGRESS_DELAY", "0")];
    let Some(r) = w.fw_on_tty(&main, &["add", "../wt", "-b", "x"], &now) else {
        prerequisite_missing("no `script` to make a terminal");
        return;
    };
    let out = r.out();
    assert!(w.base.join("wt/app/package.json").is_file(), "{out}");
    assert!(out.contains("worktree added in "), "{out}");
    assert!(!out.contains("Updating files"), "{out}");
    assert!(!out.contains("Preparing worktree"), "{out}");
    // git's errors still come through.
    let r = w.fw(&main, &["add", "../wt", "-b", "y"]);
    r.assert_fails();
    assert!(r.err().contains("already exists"), "{}", r.err());
}

#[test]
fn install_takes_root_and_a_unique_last_directory_name() {
    let w = World::new();
    let main = w.main();
    w.commit(
        &main,
        &[
            ("package.json", r#"{"name":"top"}"#),
            ("package-lock.json", &lockfile("top")),
            ("provision/lambda/package.json", r#"{"name":"lambda"}"#),
            ("provision/lambda/package-lock.json", &lockfile("lambda")),
            ("tools/app/package.json", r#"{"name":"app2"}"#),
            ("tools/app/package-lock.json", &lockfile("app2")),
        ],
        "more projects",
    );
    let r = w.fw(&main, &["install", "root"]);
    r.assert_ok();
    assert!(r.out().contains("npm ci . ("), "{}", r.out());
    assert!(main.join("node_modules/.package-lock.json").is_file());
    assert!(!main.join("app/node_modules").exists(), "only the root");

    let r = w.fw(&main, &["install", "lambda"]);
    r.assert_ok();
    assert!(r.out().contains("npm ci provision/lambda ("), "{}", r.out());

    // `app` is a project's path, so it is that one, not tools/app.
    let r = w.fw(&main, &["install", "app"]);
    r.assert_ok();
    assert!(!main.join("tools/app/node_modules").exists());

    w.commit(
        &main,
        &[
            ("other/lambda/package.json", r#"{"name":"l2"}"#),
            ("other/lambda/package-lock.json", &lockfile("l2")),
        ],
        "a second lambda",
    );
    let r = w.fw(&main, &["install", "lambda"]);
    r.assert_fails();
    assert!(
        r.err()
            .contains("lambda matches several projects: other/lambda, provision/lambda"),
        "{}",
        r.err()
    );
    assert!(!main.join("other/lambda/node_modules").exists());
}

#[test]
fn cache_ls_shows_an_older_layout_apart_and_prune_legacy_removes_it() {
    let w = World::new();
    let main = w.main();
    let key = "0123456789abcdef-v20.0.0";
    let current = w.cache.join("app-1234abcd/_root").join(key);
    fs::create_dir_all(&current).unwrap();
    fs::write(
        w.cache.join("app-1234abcd/_root").join(format!("{key}.ok")),
        "",
    )
    .unwrap();
    // The older layout: no hash after the repository's name, and the root
    // project's entries right in it, holding packages.
    let old_root = w.cache.join("app").join(key);
    fs::create_dir_all(old_root.join("left-pad")).unwrap();
    fs::create_dir_all(w.cache.join("app/web").join(key)).unwrap();

    let r = w.fw(&main, &["cache", "ls"]);
    r.assert_ok();
    let out = r.out();
    let lines: Vec<&str> = out.lines().collect();
    assert!(lines[0].starts_with("REPO "), "{out}");
    assert!(
        lines[1].starts_with(&format!("app-1234abcd  .    {key}  ")),
        "{out}"
    );
    assert_eq!(
        lines[2],
        format!("1 entry in {}", w.cache.display()),
        "{out}"
    );
    assert!(!out.contains("left-pad"), "{out}");
    assert!(out.contains("\nLEGACY  LAST USED\napp     "), "{out}");
    assert!(
        out.contains("1 directory of an older layout, not used any more; `fast-worktree cache prune --legacy` removes them"),
        "{out}"
    );

    // A plain prune leaves it alone.
    let r = w.fw(&main, &["cache", "prune", "--older-than", "0"]);
    r.assert_ok();
    assert!(old_root.join("left-pad").exists(), "{}", r.out());

    let r = w.fw(&main, &["cache", "prune", "--legacy"]);
    r.assert_ok();
    assert!(
        r.out().contains("pruned app (older layout)\n"),
        "{}",
        r.out()
    );
    assert!(!w.cache.join("app").exists());
    assert!(!w.fw(&main, &["cache", "ls"]).out().contains("LEGACY"));
}

#[test]
fn remove_delete_branch_finds_a_branch_merged_on_origin_or_into_the_default_branch() {
    let w = World::new();
    let main = w.main();
    // No upstream, merged on origin, while the main checkout is behind.
    w.fw(&main, &["add", "../wt", "-b", "local", "HEAD"])
        .assert_ok();
    let wt = w.base.join("wt");
    w.commit(&wt, &[("new.txt", "x")], "work");
    let up = w.base.join("upstream");
    w.git(
        &up,
        &["pull", "-q", "--ff-only", wt.to_str().unwrap(), "local"],
    );
    w.git(&main, &["fetch", "-q", "origin"]);
    assert_ne!(
        w.git(&main, &["rev-parse", "HEAD"]),
        w.git(&main, &["rev-parse", "origin/trunk"]),
        "the main checkout is behind"
    );
    let r = w.fw(&main, &["remove", "../wt", "--delete-branch"]);
    r.assert_ok();
    assert!(r.out().contains("deleted branch local"), "{}", r.out());
    assert!(!wt.exists());
    assert!(w.git(&main, &["branch", "--list", "local"]).is_empty());

    // Merged into the local default branch, while the main checkout is on
    // another branch and origin does not have it.
    w.git(&main, &["switch", "-q", "-c", "elsewhere", "trunk"]);
    w.fw(&main, &["add", "../wt2", "-b", "local2", "HEAD"])
        .assert_ok();
    let wt2 = w.base.join("wt2");
    w.commit(&wt2, &[("other.txt", "y")], "more work");
    w.git(&main, &["branch", "-f", "trunk", "local2"]);
    let r = w.fw(&main, &["remove", "../wt2", "--delete-branch"]);
    r.assert_ok();
    assert!(r.out().contains("deleted branch local2"), "{}", r.out());
    assert!(w.git(&main, &["branch", "--list", "local2"]).is_empty());
}

/// A lockfile whose dependencies `native` (at `version`) and `other` have
/// install scripts.
fn lockfile_scripted(name: &str, version: &str) -> String {
    format!(
        r#"{{"name":"{name}","lockfileVersion":3,"requires":true,"packages":{{"":{{"name":"{name}"}},"node_modules/dep":{{"version":"1.0.0"}},"node_modules/native":{{"version":"{version}","hasInstallScript":true}},"node_modules/other":{{"version":"1.0.0","hasInstallScript":true}}}}}}"#
    )
}

/// Give `lib` a postinstall too and `app` dependencies with install
/// scripts.
fn with_scripts_everywhere(w: &World) {
    let main = w.main();
    w.commit(
        &main,
        &[
            (
                "lib/package.json",
                r#"{"name":"lib","version":"1.0.0","scripts":{"postinstall":"echo lib"}}"#,
            ),
            ("app/package-lock.json", &lockfile_scripted("app", "1.0.0")),
        ],
        "scripts",
    );
}

#[test]
fn npm_ci_runs_for_every_project_at_once_and_their_scripts_one_at_a_time() {
    let w = World::new();
    let main = w.main();
    with_scripts_everywhere(&w);
    let rdv = w.base.join("rdv");
    let busy = w.base.join("busy");
    let r = w.fw_with(
        &main,
        &["install"],
        &[
            // Each npm ci waits for the other one to start.
            ("FAKE_NPM_RDV", rdv.to_str().unwrap()),
            ("FAKE_NPM_TOGETHER", "2"),
            // Two scripts running at once fail.
            ("FAKE_NPM_EXCLUSIVE", busy.to_str().unwrap()),
        ],
    );
    r.assert_ok();
    let log = w.npm_log();
    for d in ["app", "lib"] {
        let p = main.join(d);
        assert!(
            log.contains(&format!("ci --ignore-scripts {}", p.display())),
            "{log}"
        );
        assert!(
            log.contains(&format!("run postinstall {}", p.display())),
            "{log}"
        );
        assert!(r.out().contains(&format!("npm ci {d} (")), "{}", r.out());
    }
    // The dependencies' install scripts, by name, before the project's own.
    let app = main.join("app");
    let rebuild = log
        .find(&format!("rebuild native {}", app.display()))
        .unwrap_or_else(|| panic!("{log}"));
    let post = log
        .find(&format!("run postinstall {}", app.display()))
        .unwrap();
    assert!(rebuild < post, "{log}");
    assert!(app.join("node_modules/other/built").is_file());
    assert!(!app
        .join("node_modules/.fast-worktree-scripts-pending")
        .exists());
    assert_eq!(w.fw(&main, &["check"]).out(), "deps ok (2 projects)\n");
}

/// Hold an exclusive `flock` on `path` while the value lives.
fn hold_lock(path: &Path) -> HeldFillLock {
    use std::os::unix::io::AsRawFd;
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let f = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .unwrap();
    // SAFETY: a valid descriptor, unlocked when the file is closed.
    assert_eq!(
        unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );
    HeldFillLock(f)
}

/// The seconds in `<what> (<took>s, waited <waited>s for lifecycle lock)`.
fn took_and_waited(out: &str, what: &str) -> Option<(f64, f64)> {
    let line = out.lines().find(|l| l.starts_with(what))?;
    let inner = line.rsplit_once('(')?.1.strip_suffix(')')?;
    let (took, waited) = inner.split_once(", waited ")?;
    let waited = waited.strip_suffix("s for lifecycle lock")?;
    Some((took.strip_suffix('s')?.parse().ok()?, waited.parse().ok()?))
}

#[test]
fn the_wait_for_the_lifecycle_lock_is_shown_apart() {
    let w = World::new();
    let main = w.main();
    // app's postinstall takes the lock, which makes its file.
    w.fw(&main, &["install"]).assert_ok();
    let lock_file = fs::read_dir(&w.cache)
        .unwrap()
        .flatten()
        .map(|e| e.path().join("lifecycle.lock"))
        .find(|p| p.is_file())
        .expect("a lifecycle lock");
    fs::remove_dir_all(main.join("app/node_modules")).unwrap();
    let lock = hold_lock(&lock_file);
    let mut c = Command::new(env!("CARGO_BIN_EXE_fast-worktree"));
    w.env(&mut c);
    let start = std::time::Instant::now();
    let child = c
        .args(["install", "app"])
        .current_dir(&main)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // The tree is there (cloned, or made by `npm ci --ignore-scripts`) right
    // before its postinstall takes the lock. Held from then on, not from
    // the spawn: a loaded machine can take longer than any fixed sleep to
    // get the child that far.
    wait_until("the tree before its scripts", || {
        main.join("app/node_modules/.package-lock.json").is_file()
    });
    std::thread::sleep(std::time::Duration::from_millis(1500));
    drop(lock);
    let r = Run(child.wait_with_output().unwrap());
    let wall = start.elapsed().as_secs_f64();
    r.assert_ok();
    // npm ci, or on macOS a clone from the cache, whose postinstall waits.
    let (took, waited) = took_and_waited(&r.out(), "npm ci app (")
        .or_else(|| took_and_waited(&r.out(), "clone  app from "))
        .unwrap_or_else(|| panic!("{}", r.out()));
    assert!(waited >= 1.0, "{}", r.out());
    // The time it took and the wait add up to no more than the run (each
    // is rounded to 0.1s): the wait is not counted in the time as well.
    assert!(
        took + waited <= wall + 0.15,
        "the wait is in the time ({wall:.2}s in all): {}",
        r.out()
    );
}

#[test]
fn a_failing_rebuild_falls_back_to_npm_ci_with_its_scripts() {
    let w = World::new();
    let main = w.main();
    with_scripts_everywhere(&w);
    let r = w.fw_with(
        &main,
        &["install", "app"],
        &[("FAKE_NPM_REBUILD_FAIL", "1")],
    );
    r.assert_ok();
    assert!(
        r.out()
            .contains("note   app: npm rebuild failed, running npm ci with its scripts"),
        "{}",
        r.out()
    );
    let app = main.join("app");
    assert!(
        w.npm_log()
            .contains(&format!("ci --prefer-offline {}", app.display())),
        "{}",
        w.npm_log()
    );
    assert!(app.join("node_modules/.package-lock.json").is_file());
    assert!(!app
        .join("node_modules/.fast-worktree-scripts-pending")
        .exists());
}

#[test]
fn no_script_runs_when_npm_ignores_scripts() {
    let w = World::new();
    let main = w.main();
    with_scripts_everywhere(&w);
    let r = w.fw_with(&main, &["install"], &[("FAKE_NPM_IGNORE_SCRIPTS", "1")]);
    r.assert_ok();
    assert_eq!(w.count("run "), 0, "{}", w.npm_log());
    assert_eq!(w.count("rebuild "), 0, "{}", w.npm_log());
}

#[test]
fn a_tree_whose_scripts_did_not_finish_is_installed_again() {
    let w = World::new();
    let main = w.main();
    w.fw(&main, &["install", "app"]).assert_ok();
    // As if the install had been stopped between npm ci and its scripts.
    fs::write(
        main.join("app/node_modules/.fast-worktree-scripts-pending"),
        "",
    )
    .unwrap();
    let r = w.fw(&main, &["check", "--quiet"]);
    assert!(r.out().contains("missing deps: app (npm)"), "{}", r.out());
    let r = w.fw(&main, &["install", "app"]);
    r.assert_ok();
    assert!(
        r.out().contains(
            "note   app: the install scripts in node_modules did not finish, installing again"
        ),
        "{}",
        r.out()
    );
    // From the cache on macOS: the entry was stored after the scripts.
    assert!(
        r.out().contains("npm ci app (") || r.out().contains("clone  app from "),
        "{}",
        r.out()
    );
    let r = w.fw(&main, &["check", "--quiet"]);
    assert!(!r.out().contains("app"), "{}", r.out());
}

#[test]
fn a_git_dependency_is_installed_with_its_scripts_under_the_lock() {
    let w = World::new();
    let main = w.main();
    let git_lock = r#"{"name":"app","lockfileVersion":3,"requires":true,"packages":{"":{"name":"app"},"node_modules/dep":{"version":"1.0.0","resolved":"git+ssh://git@example.com/dep.git#0123456789abcdef0123456789abcdef01234567"}}}"#;
    w.commit(&main, &[("app/package-lock.json", git_lock)], "git dep");
    w.fw(&main, &["install", "app"]).assert_ok();
    let app = main.join("app");
    assert!(
        w.npm_log()
            .contains(&format!("ci --prefer-offline {}", app.display())),
        "{}",
        w.npm_log()
    );
    assert_eq!(w.count("run "), 0, "npm ci ran them: {}", w.npm_log());
}

#[cfg(target_os = "macos")]
#[test]
fn a_delta_install_rebuilds_only_the_changed_dependencies() {
    let w = World::new();
    let main = w.main();
    with_scripts_everywhere(&w);
    w.fw(&main, &["add", "../wt1", "-b", "a", "HEAD"])
        .assert_ok();
    w.commit(
        &main,
        &[("app/package-lock.json", &lockfile_scripted("app", "1.1.0"))],
        "bump native",
    );
    let r = w.fw(&main, &["add", "../wt2", "-b", "b", "HEAD"]);
    r.assert_ok();
    assert!(r.out().contains("delta  app from "), "{}", r.out());
    let app = w.base.join("wt2/app");
    let log = w.npm_log();
    assert!(
        log.contains(&format!("install --ignore-scripts {}", app.display())),
        "{log}"
    );
    let rebuilds: Vec<&str> = log
        .lines()
        .filter(|l| l.starts_with("rebuild ") && l.ends_with(&app.display().to_string()))
        .collect();
    assert_eq!(
        rebuilds,
        vec![format!("rebuild native {}", app.display())],
        "{log}"
    );
    assert!(
        log.contains(&format!("run postinstall {}", app.display())),
        "{log}"
    );
}

/// The real npm on `PATH`, in a temp directory of its own: no user config,
/// a cache of its own. `None` when there is no npm (the test is skipped).
fn real_npm_env(base: &Path) -> Option<Vec<(String, String)>> {
    let path = std::env::var("PATH").ok()?;
    let ok = Command::new("npm")
        .arg("-v")
        .env("PATH", &path)
        .output()
        .is_ok_and(|o| o.status.success());
    if !ok {
        return None;
    }
    fs::write(base.join("npmrc"), "").unwrap();
    let v = |k: &str, p: PathBuf| (k.to_string(), p.display().to_string());
    Some(vec![
        ("PATH".into(), path),
        v("npm_config_userconfig", base.join("npmrc")),
        v("npm_config_cache", base.join("npm-cache")),
        v("FAST_WORKTREE_CACHE", base.join("fw-cache")),
        v("SCRIPT_LOG", base.join("scripts.log")),
        ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ("GIT_AUTHOR_NAME".into(), "t".into()),
        ("GIT_AUTHOR_EMAIL".into(), "t@example.com".into()),
        ("GIT_COMMITTER_NAME".into(), "t".into()),
        ("GIT_COMMITTER_EMAIL".into(), "t@example.com".into()),
    ])
}

/// A script that appends `<what>` to `$SCRIPT_LOG` (and, with `file`, writes
/// that file).
fn logging_script(what: &str, file: Option<&str>) -> String {
    let write = file.map_or(String::new(), |f| {
        format!(
            "f.mkdirSync(require('path').dirname('{f}'),{{recursive:true}});f.writeFileSync('{f}','built by '+process.env.npm_lifecycle_event);"
        )
    });
    format!(
        "node -e \"const f=require('fs');{write}f.appendFileSync(process.env.SCRIPT_LOG,'{what}\\\\n')\""
    )
}

#[test]
fn with_the_real_npm_the_tree_is_the_one_npm_ci_makes() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let Some(env) = real_npm_env(&base) else {
        prerequisite_missing("no npm on PATH");
        return;
    };
    let run = |dir: &Path, prog: &str, args: &[&str]| {
        let out = Command::new(prog)
            .args(args)
            .current_dir(dir)
            .envs(env.iter().map(|(k, v)| (k, v)))
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{prog} {args:?}: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    // A dependency with an install script that builds a file, as a native
    // addon's `node-gyp rebuild` does, packed as a tarball next to the
    // checkouts (every checkout's `app` is two levels below `base`).
    let dep = base.join("dep");
    fs::create_dir_all(&dep).unwrap();
    let dep_pkg = serde_json::json!({
        "name": "dep", "version": "1.0.0",
        "scripts": {
            "install": logging_script("dep install", Some("build/Release/addon.node")),
            "postinstall": logging_script("dep postinstall", None),
        }
    });
    fs::write(dep.join("package.json"), dep_pkg.to_string()).unwrap();
    run(&dep, "npm", &["pack", "-q"]);
    let up = base.join("upstream");
    let app_up = up.join("app");
    fs::create_dir_all(&app_up).unwrap();
    let app_pkg = serde_json::json!({
        "name": "app", "version": "1.0.0",
        "dependencies": { "dep": "file:../../dep/dep-1.0.0.tgz" },
        "scripts": {
            "preinstall": logging_script("app preinstall", None),
            "postinstall": logging_script("app postinstall", Some("generated.txt")),
            "prepare": logging_script("app prepare", None),
        }
    });
    fs::write(app_up.join("package.json"), app_pkg.to_string()).unwrap();
    run(
        &app_up,
        "npm",
        &[
            "install",
            "--package-lock-only",
            "--offline",
            "--no-audit",
            "--no-fund",
        ],
    );
    fs::write(up.join(".gitignore"), "node_modules/\ngenerated.txt\n").unwrap();
    run(&up, "git", &["init", "-q", "-b", "trunk"]);
    run(&up, "git", &["add", "-A"]);
    run(&up, "git", &["commit", "-qm", "init"]);
    run(&base, "git", &["clone", "-q", "upstream", "reference"]);
    run(&base, "git", &["clone", "-q", "upstream", "main"]);

    let log = base.join("scripts.log");
    // Making the lockfile ran the project's scripts too.
    fs::write(&log, "").unwrap();
    run(
        &base.join("reference/app"),
        "npm",
        &["ci", "--prefer-offline", "--no-audit", "--no-fund"],
    );
    let reference_log = fs::read_to_string(&log).unwrap();
    fs::write(&log, "").unwrap();
    run(
        &base.join("main"),
        env!("CARGO_BIN_EXE_fast-worktree"),
        &["install"],
    );
    let ours_log = fs::read_to_string(&log).unwrap();

    let (r, m) = (base.join("reference/app"), base.join("main/app"));
    for f in [
        "node_modules/.package-lock.json",
        "node_modules/dep/build/Release/addon.node",
        "node_modules/dep/package.json",
        "generated.txt",
    ] {
        assert_eq!(
            fs::read(r.join(f)).unwrap(),
            fs::read(m.join(f)).unwrap_or_default(),
            "{f}"
        );
    }
    // Every script once; the dependency's before the project's own.
    let sorted = |s: &str| {
        let mut v: Vec<&str> = s.lines().collect();
        v.sort();
        v.join("\n")
    };
    assert_eq!(sorted(&ours_log), sorted(&reference_log), "{ours_log}");
    let at = |what: &str| {
        ours_log
            .find(what)
            .unwrap_or_else(|| panic!("{what}: {ours_log}"))
    };
    assert!(at("dep postinstall") < at("app postinstall"), "{ours_log}");
    assert!(at("app postinstall") < at("app prepare"), "{ours_log}");
    assert!(!m
        .join("node_modules/.fast-worktree-scripts-pending")
        .exists());
}

// ---- 0.3: [[clone]] ----

/// A fake CocoaPods. `pod --version` prints the `.pod-version` of the
/// directory it runs in, as a version manager picks one per directory
/// (default 1.15.2); `pod install` makes `Pods` with `Manifest.lock` (a copy of
/// `Podfile.lock`), a text file and a binary one holding the project's
/// absolute path. Each install is logged.
const FAKE_POD: &str = r#"#!/bin/sh
case "$1" in
  --version) cat .pod-version 2>/dev/null || echo 1.15.2 ;;
  install)
    echo "install $(pwd -P)" >> "$FAKE_POD_LOG"
    if [ -n "$FAKE_POD_FAIL" ]; then echo "pod: simulated failure" >&2; exit 1; fi
    mkdir -p Pods/Target
    cp Podfile.lock Pods/Manifest.lock
    pwd -P > Pods/Target/paths.xcconfig
    printf 'bin\000%s' "$(pwd -P)" > Pods/Target/binary
    ;;
  *) echo "fake pod: unexpected $*" >&2; exit 1 ;;
esac
"#;

/// `app` with its preset, and `ios/Pods` written out; `lib` is not listed.
const PODS_CONFIG: &str = r#"# app only, and the pods
[[clone]]
preset = "npm"
dir = "app"

[[clone]]
path = "ios/Pods"
key = ["ios/Podfile.lock"]
key_commands = ["pod --version"]
install = "pod install"
verify = "test -f Manifest.lock"
rewrite_paths = true
after = ['echo "after $(pwd -P)" >> "$HOOK_LOG"']
"#;

impl World {
    /// Commit `config` as `.fast-worktree.toml` and `ios/Podfile.lock` to
    /// the upstream, and bring the main checkout up to it, so that
    /// `origin/trunk` has them. Puts the fake `pod` on `PATH`.
    fn with_config(&self, config: &str) {
        let up = self.base.join("upstream");
        write_exe(&self.base.join("bin/pod"), FAKE_POD);
        self.commit(
            &up,
            &[
                (".fast-worktree.toml", config),
                ("ios/Podfile.lock", "PODFILE CHECKSUM: 1\n"),
                (".gitignore", "node_modules/\nios/Pods/\napp/build/\n"),
            ],
            "clone config",
        );
        self.git(&self.main(), &["pull", "-q", "--ff-only"]);
    }

    fn pod_log(&self) -> String {
        fs::read_to_string(self.base.join("pod.log")).unwrap_or_default()
    }

    /// The names of the cache entries of one target (by its slug).
    fn entry_names(&self, cache: &Path, slug: &str) -> Vec<String> {
        let mut v: Vec<String> = fs::read_dir(cache)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.file_name() != "trash" && e.path().is_dir())
            .flat_map(|repo| {
                fs::read_dir(repo.path().join(slug))
                    .into_iter()
                    .flatten()
                    .flatten()
            })
            .filter(|e| e.path().is_dir())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    }
}

#[test]
fn listed_targets_only_and_the_others_are_left_alone() {
    let w = World::new();
    let main = w.main();
    w.with_config("[[clone]]\npreset = \"npm\"\ndir = \"app\"\n");
    let r = w.fw(&main, &["add", "../wt", "-b", "x"]);
    r.assert_ok();
    let wt = w.base.join("wt");
    assert!(r.out().contains("npm ci app ("), "{}", r.out());
    assert!(!r.out().contains("lib"), "{}", r.out());
    assert!(wt.join("app/node_modules/.package-lock.json").is_file());
    assert!(!wt.join("lib/node_modules").exists());
    assert!(!w.npm_log().contains("/lib"), "{}", w.npm_log());
    // check and install see only app.
    assert_eq!(w.fw(&wt, &["check"]).out(), "deps ok (1 projects)\n");
    let r = w.fw(&wt, &["install"]);
    r.assert_ok();
    assert!(!r.out().contains("lib"), "{}", r.out());
    let r = w.fw(&wt, &["install", "lib"]);
    r.assert_fails();
    assert!(r.err().contains("the projects are: app"), "{}", r.err());
    // The post-checkout hook clones app only.
    std::os::unix::fs::symlink(
        env!("CARGO_BIN_EXE_fast-worktree"),
        w.base.join("bin/fast-worktree"),
    )
    .unwrap();
    write_exe(
        &main.join(".git/hooks/post-checkout"),
        "#!/bin/sh\nfast-worktree check --post-checkout \"$@\" || true\n",
    );
    let r = w.git_run(
        &main,
        &["worktree", "add", "../wt2", "-b", "y", "origin/trunk"],
        &[],
    );
    r.assert_ok();
    assert!(!r.all().contains("lib"), "{}", r.all());
    assert!(!w.base.join("wt2/lib/node_modules").exists());
}

#[test]
fn auto_detection_and_a_clone_of_every_project_do_the_same() {
    let auto = World::new();
    auto.fw(&auto.main(), &["add", "../wt", "-b", "x"])
        .assert_ok();
    let listed = World::new();
    listed.with_config(
        "[[clone]]\npreset = \"npm\"\ndir = \"app\"\n[[clone]]\npreset = \"npm\"\npath = \"lib/node_modules\"\n",
    );
    listed
        .fw(&listed.main(), &["add", "../wt", "-b", "x"])
        .assert_ok();
    for w in [&auto, &listed] {
        assert_eq!(w.count("ci "), 2, "{}", w.npm_log());
        assert_eq!(w.count("run postinstall"), 1, "{}", w.npm_log());
        assert_eq!(
            fs::read_to_string(w.base.join("wt/app/node_modules/.fast-worktree-key")).unwrap(),
            fs::read_to_string(auto.base.join("wt/app/node_modules/.fast-worktree-key")).unwrap()
        );
    }
    // The same cache entries, by the same names as before [[clone]].
    for slug in ["app", "lib"] {
        let a = auto.entry_names(&auto.cache, slug);
        assert_eq!(a, listed.entry_names(&listed.cache, slug), "{slug}");
        if cfg!(target_os = "macos") {
            assert_eq!(a.len(), 1);
            assert!(a[0].ends_with("-v20.0.0") && a[0].len() == 16 + 8, "{a:?}");
        }
    }
}

#[test]
fn a_clone_without_a_preset_is_installed_then_cloned() {
    let w = World::new();
    let main = w.main();
    w.with_config(PODS_CONFIG);
    let r = w.fw(&main, &["add", "../wt1", "-b", "a"]);
    r.assert_ok();
    let wt1 = w.base.join("wt1");
    assert!(
        r.out().contains("install ios/Pods (pod install, "),
        "{}",
        r.out()
    );
    assert_eq!(
        w.pod_log(),
        format!("install {}\n", wt1.join("ios").display())
    );
    assert!(wt1.join("ios/Pods/Manifest.lock").is_file());
    assert!(wt1.join("ios/Pods/.fast-worktree-key").is_file());
    assert!(
        w.hook_log()
            .contains(&format!("after {}\n", wt1.join("ios").display())),
        "{}",
        w.hook_log()
    );
    // The presets first, then the rest: app before ios/Pods.
    let out = r.out();
    assert!(out.find("npm ci app").unwrap() < out.find("install ios/Pods").unwrap());
    status_is_clean(&w, &wt1);

    let r = w.fw(&main, &["add", "../wt2", "-b", "b"]);
    r.assert_ok();
    let wt2 = w.base.join("wt2");
    let paths = |wt: &Path| fs::read_to_string(wt.join("ios/Pods/Target/paths.xcconfig")).unwrap();
    if cfg!(target_os = "macos") {
        let entries = w.entry_names(&w.cache, "ios__Pods");
        assert_eq!(entries.len(), 1, "{entries:?}");
        assert_eq!(entries[0].len(), 16 + 1 + 8, "{entries:?}");
        assert!(r.out().contains("clone  ios/Pods from "), "{}", r.out());
        assert!(r.out().contains(&entries[0]), "{}", r.out());
        assert_eq!(w.pod_log().lines().count(), 1, "no second pod install");
        // rewrite_paths: text files point here now, binary ones are left.
        assert_eq!(paths(&wt2), format!("{}\n", wt2.join("ios").display()));
        let bin = fs::read(wt2.join("ios/Pods/Target/binary")).unwrap();
        assert!(String::from_utf8_lossy(&bin).ends_with(&wt1.join("ios").display().to_string()));
    } else {
        assert!(
            r.out().contains("install ios/Pods (pod install, "),
            "{}",
            r.out()
        );
        assert_eq!(w.pod_log().lines().count(), 2);
    }
    assert!(w
        .hook_log()
        .contains(&format!("after {}\n", wt2.join("ios").display())));

    if cfg!(target_os = "macos") {
        // Without the cache: from a worktree with the same key files.
        let other = w.base.join("cache2");
        let other = other.to_str().unwrap();
        let r = w.fw_with(
            &main,
            &["add", "../wt3", "-b", "c"],
            &[("FAST_WORKTREE_CACHE", other)],
        );
        r.assert_ok();
        let wt3 = w.base.join("wt3");
        assert!(
            r.out().contains(&format!(
                "clone  ios/Pods from {}",
                wt1.join("ios/Pods").display()
            )),
            "{}",
            r.out()
        );
        assert_eq!(paths(&wt3), format!("{}\n", wt3.join("ios").display()));
        assert_eq!(w.pod_log().lines().count(), 1);
        // A worktree whose Pods record our key lends them as they are
        // (verify runs in the clone, not there).
        let cache3 = w.base.join("cache3");
        let cache3 = cache3.to_str().unwrap();
        let r = w.fw_with(&main, &["plan"], &[("FAST_WORKTREE_CACHE", cache3)]);
        assert!(
            r.out().contains(&format!(
                "ios/Pods (clone)\n  from  worktree {} (verify after the clone)\n",
                wt1.join("ios/Pods").display()
            )),
            "{}",
            r.out()
        );
        // Not from one whose Pods were made from another key, nor, without
        // a record, where verify fails, nor one with another pod --version.
        fs::write(
            wt2.join("ios/Pods/.fast-worktree-key"),
            "0000000000000000-00000000\n",
        )
        .unwrap();
        for wt in [&wt1, &wt3] {
            fs::remove_file(wt.join("ios/Pods/.fast-worktree-key")).unwrap();
        }
        fs::remove_file(wt1.join("ios/Pods/Manifest.lock")).unwrap();
        let r = w.fw_with(&main, &["plan"], &[("FAST_WORKTREE_CACHE", cache3)]);
        assert!(
            r.out().contains(&format!(
                "  not   worktree {}: verify failed there",
                wt1.display()
            )),
            "{}",
            r.out()
        );
        assert!(
            r.out().contains(&format!(
                "  not   worktree {}: its ios/Pods was made from other key files or tools",
                wt2.display()
            )),
            "{}",
            r.out()
        );
        // wt3 passes verify, but its pod is another version.
        fs::write(wt3.join("ios/.pod-version"), "1.16.0\n").unwrap();
        let r = w.fw_with(&main, &["plan"], &[("FAST_WORKTREE_CACHE", cache3)]);
        assert!(
            r.out().contains(&format!(
                "  not   worktree {}: key_commands print something else there",
                wt3.display()
            )),
            "{}",
            r.out()
        );
        let r = w.fw_with(
            &main,
            &["add", "../wt4", "-b", "d"],
            &[("FAST_WORKTREE_CACHE", cache3)],
        );
        r.assert_ok();
        assert!(
            r.out().contains("install ios/Pods (pod install, "),
            "{}",
            r.out()
        );
        assert_eq!(w.pod_log().lines().count(), 2);
    }
}

#[test]
fn a_clone_whose_install_or_verify_fails_is_reported() {
    let w = World::new();
    let main = w.main();
    w.with_config(PODS_CONFIG);
    let r = w.fw_with(
        &main,
        &["add", "../wt", "-b", "a"],
        &[("FAKE_POD_FAIL", "1")],
    );
    r.assert_fails();
    assert!(r.out().contains("FAILED ios/Pods:"), "{}", r.out());
    assert!(r.out().contains("pod: simulated failure"), "{}", r.out());
    let r = w.fw(&main, &["install", "--root", "../wt", "Pods"]);
    r.assert_ok();
    assert!(r.out().contains("install ios/Pods"), "{}", r.out());
    // A verify that fails after the install.
    let w = World::new();
    w.with_config(&PODS_CONFIG.replace("test -f Manifest.lock", "test -f nothing"));
    let r = w.fw(&w.main(), &["add", "../wt", "-b", "a"]);
    r.assert_fails();
    assert!(
        r.out().contains("verify failed after the install"),
        "{}",
        r.out()
    );
    assert!(!w.base.join("wt/ios/Pods").exists());
}

#[test]
fn a_preset_takes_every_override() {
    let w = World::new();
    let main = w.main();
    w.with_config(
        r#"[[clone]]
preset = "npm"
dir = "app"
install = "npm ci --legacy-peer-deps"
key_commands = ["node -v", "echo extra"]
verify = "test -f .package-lock.json"
after = ['echo "after app" >> "$HOOK_LOG"']
"#,
    );
    let r = w.fw(&main, &["add", "../wt", "-b", "a"]);
    r.assert_ok();
    let wt = w.base.join("wt");
    assert!(
        r.out().contains("install app (npm ci --legacy-peer-deps, "),
        "{}",
        r.out()
    );
    assert!(w.npm_log().contains(&format!(
        "ci --legacy-peer-deps {}",
        wt.join("app").display()
    )));
    assert!(w.hook_log().contains("after app"), "{}", w.hook_log());
    let key = fs::read_to_string(wt.join("app/node_modules/.fast-worktree-key")).unwrap();
    assert!(key.trim().ends_with("-v20.0.0-extra"), "{key}");
    if cfg!(target_os = "macos") {
        let entries = w.entry_names(&w.cache, "app");
        assert_eq!(entries, vec![key.trim().to_string()]);
        let r = w.fw(&main, &["add", "../wt2", "-b", "b"]);
        r.assert_ok();
        assert!(r.out().contains("clone  app from "), "{}", r.out());
        assert_eq!(w.hook_log().matches("after app").count(), 2);
    }
    // verify failing after npm's install fails it.
    let w = World::new();
    w.with_config("[[clone]]\npreset = \"npm\"\ndir = \"app\"\nverify = \"test -f nothing\"\n");
    let r = w.fw(&w.main(), &["add", "../wt", "-b", "a"]);
    r.assert_fails();
    assert!(
        r.out().contains("verify failed after the install"),
        "{}",
        r.out()
    );
    assert!(!w.base.join("wt/app/node_modules").exists());
}

/// A build cache: no install, `verify` says when it is good.
const BUILD_CONFIG: &str = r#"[[clone]]
preset = "npm"
dir = "app"

[[clone]]
path = "app/build"
key = ["app/package-lock.json"]
verify = "test -f out.txt"
"#;

#[test]
fn remove_keeps_a_build_cache_for_the_next_worktree() {
    let w = World::new();
    let main = w.main();
    w.with_config(BUILD_CONFIG);
    let r = w.fw(&main, &["add", "../wt1", "-b", "a"]);
    r.assert_ok();
    assert!(
        r.out()
            .contains("note   app/build: nothing to clone it from and no install to make it"),
        "{}",
        r.out()
    );
    let wt1 = w.base.join("wt1");
    fs::create_dir_all(wt1.join("app/build")).unwrap();
    fs::write(wt1.join("app/build/out.txt"), "built\n").unwrap();
    let r = w.fw(&main, &["remove", "../wt1"]);
    r.assert_ok();
    assert!(!wt1.exists());
    if !cfg!(target_os = "macos") {
        assert!(!r.out().contains("cache  app/build kept as"), "{}", r.out());
        return;
    }
    assert!(r.out().contains("cache  app/build kept as "), "{}", r.out());
    let entries = w.entry_names(&w.cache, "app__build");
    assert_eq!(entries.len(), 1, "{entries:?}");

    // The next worktree clones it.
    let r = w.fw(&main, &["add", "../wt2", "-b", "b"]);
    r.assert_ok();
    let wt2 = w.base.join("wt2");
    assert!(r.out().contains("clone  app/build from "), "{}", r.out());
    assert_eq!(
        fs::read_to_string(wt2.join("app/build/out.txt")).unwrap(),
        "built\n"
    );
    // Its key went with it: install --changed leaves it.
    let r = w.fw(&wt2, &["install", "--changed", "build"]);
    assert!(
        r.out().contains("skip   app/build (up to date)"),
        "{}",
        r.out()
    );
    // An entry with that key is there: removing wt2 adds nothing.
    let r = w.fw(&main, &["remove", "../wt2"]);
    r.assert_ok();
    assert!(!r.out().contains("cache  app/build kept as"), "{}", r.out());
    assert_eq!(w.entry_names(&w.cache, "app__build"), entries);

    // hook remove: a worktree it keeps (changes) gives nothing; one that
    // goes for good gives its build.
    fs::remove_dir_all(w.cache.join(Path::new(&w.entry_dir(&entries[0])))).unwrap();
    let wt = w.hook_worktree("kept");
    fs::create_dir_all(wt.join("app/build")).unwrap();
    fs::write(wt.join("app/build/out.txt"), "kept\n").unwrap();
    fs::write(wt.join("notes.txt"), "wip").unwrap();
    let r = w.hook_remove(&wt);
    r.assert_ok();
    assert!(!r.all().contains("cache  app/build kept as"), "{}", r.all());
    assert!(w.entry_names(&w.cache, "app__build").is_empty());
    let wt = w.hook_worktree("gone");
    fs::create_dir_all(wt.join("app/build")).unwrap();
    fs::write(wt.join("app/build/out.txt"), "gone\n").unwrap();
    let r = w.hook_remove(&wt);
    r.assert_ok();
    assert!(r.all().contains("cache  app/build kept as "), "{}", r.all());
    assert_eq!(w.entry_names(&w.cache, "app__build").len(), 1);
}

impl World {
    /// `<repo>/app__build/<name>`, relative to the cache, of an entry.
    fn entry_dir(&self, name: &str) -> PathBuf {
        let repo = fs::read_dir(&self.cache)
            .unwrap()
            .flatten()
            .find(|e| e.path().join("app__build").join(name).is_dir())
            .unwrap()
            .file_name();
        Path::new(&repo).join("app__build").join(name)
    }
}

#[test]
fn config_init_adds_what_is_missing_and_keeps_the_rest() {
    let w = World::new();
    let main = w.main();
    let before = format!("# hooks of this repository\n{HOOKS}");
    fs::write(main.join(".fast-worktree.toml"), &before).unwrap();
    let r = w.fw(&main, &["config", "init", "--dry-run"]);
    r.assert_ok();
    assert_eq!(
        r.out(),
        "[[clone]]\npreset = \"npm\"\ndir = \"app\"\n\n[[clone]]\npreset = \"npm\"\ndir = \"lib\"\n\
         (dry run: .fast-worktree.toml was not written)\n"
    );
    assert_eq!(
        fs::read_to_string(main.join(".fast-worktree.toml")).unwrap(),
        before
    );
    let r = w.fw(&main, &["config", "init"]);
    r.assert_ok();
    assert!(
        r.out()
            .contains("add    [[clone]] preset = \"npm\", dir = \"app\"\n"),
        "{}",
        r.out()
    );
    assert!(r.out().contains("note   with [[clone]]"), "{}", r.out());
    let after = fs::read_to_string(main.join(".fast-worktree.toml")).unwrap();
    assert!(after.starts_with(&before), "{after}");
    assert_eq!(after.matches("[[clone]]").count(), 2);
    let r = w.fw(&main, &["config", "init"]);
    r.assert_ok();
    assert!(r.out().starts_with("nothing to add"), "{}", r.out());
    w.fw(&main, &["config", "check"]).assert_ok();
    // A new lockfile: init adds only that one.
    w.commit(
        &main,
        &[
            ("mobile/pubspec.lock", "packages: {}\n"),
            ("mobile/pubspec.yaml", "name: mobile\n"),
        ],
        "mobile",
    );
    let r = w.fw(&main.join("app"), &["config", "init"]);
    r.assert_ok();
    assert_eq!(
        r.out(),
        "add    [[clone]] preset = \"dart\", dir = \"mobile\"\n"
    );
}

#[test]
fn config_check_reports_unlisted_lockfiles_missing_files_and_mistakes() {
    let w = World::new();
    let main = w.main();
    // Without [[clone]]: detected, and it says so.
    let r = w.fw(&main, &["config", "check"]);
    r.assert_ok();
    assert!(
        r.out()
            .starts_with("config ok: no [[clone]] in .fast-worktree.toml,"),
        "{}",
        r.out()
    );
    // No file: nothing to check, and it says so.
    fs::remove_file(main.join(".fast-worktree.toml")).unwrap();
    let r = w.fw(&main, &["config", "check"]);
    r.assert_ok();
    assert!(
        r.out()
            .starts_with("nothing to check: no .fast-worktree.toml,"),
        "{}",
        r.out()
    );
    let write = |s: &str| fs::write(main.join(".fast-worktree.toml"), s).unwrap();
    write("[[clone]]\npreset = \"npm\"\ndir = \"app\"\n");
    let r = w.fw(&main, &["config", "check"]);
    r.assert_fails();
    assert_eq!(
        r.out(),
        "unlisted   lib/package-lock.json (npm) is in no [[clone]]; \
         `fast-worktree config init` adds it\n1 problem in .fast-worktree.toml\n"
    );
    write(
        "[[clone]]\npreset = \"npm\"\ndir = \"app\"\n[[clone]]\npreset = \"npm\"\ndir = \"lib\"\n\
         [[clone]]\npath = \"ios/Pods\"\nkey = [\"ios/Podfile.lock\"]\npaht = 1\n\
         [[clone]]\npreset = \"yarn\"\n",
    );
    let r = w.fw(&main.join("lib"), &["config", "check"]);
    r.assert_fails();
    assert_eq!(
        r.out(),
        "invalid    unknown key `paht` in clone[2]\n\
         invalid    clone[3]: unknown preset `yarn` (known: npm, dart, bundler)\n\
         missing    clone[2]: ios/Podfile.lock does not exist\n\
         3 problems in .fast-worktree.toml\n"
    );
    write(
        "[[clone]]\npreset = \"npm\"\ndir = \"app\"\n[[clone]]\npreset = \"npm\"\ndir = \"lib\"\n",
    );
    let r = w.fw(&main, &["config", "check"]);
    r.assert_ok();
    assert!(r.out().starts_with("config ok"), "{}", r.out());
    // Installing with a mistake in [[clone]] says where it is.
    write("[[clone]]\npreset = \"npm\"\npath = \"app/vendor\"\n");
    let r = w.fw(&main, &["install"]);
    r.assert_fails();
    assert!(
        r.err().contains("clone[0]: path `app/vendor`"),
        "{}",
        r.err()
    );
    // check exits 0 as always, says why, and lists nothing in place of it.
    let r = w.fw(&main, &["check"]);
    r.assert_ok();
    assert_eq!(r.out(), "");
    assert!(
        r.err().contains("clone[0]: path `app/vendor`"),
        "{}",
        r.err()
    );
}

#[test]
fn config_check_staged_reads_the_index() {
    let w = World::new();
    let main = w.main();
    let file = main.join(".fast-worktree.toml");
    let both =
        "[[clone]]\npreset = \"npm\"\ndir = \"app\"\n[[clone]]\npreset = \"npm\"\ndir = \"lib\"\n";
    // Only on disk: nothing in the index to check.
    w.git(&main, &["rm", "-q", "--cached", ".fast-worktree.toml"]);
    fs::write(&file, both).unwrap();
    let r = w.fw(&main, &["config", "check", "--staged"]);
    r.assert_ok();
    assert!(
        r.out()
            .starts_with("nothing to check: no .fast-worktree.toml in the index,"),
        "{}",
        r.out()
    );
    // The index has a [[clone]] for app only; the file on disk has both.
    fs::write(&file, "[[clone]]\npreset = \"npm\"\ndir = \"app\"\n").unwrap();
    w.git(&main, &["add", ".fast-worktree.toml"]);
    fs::write(&file, both).unwrap();
    w.fw(&main, &["config", "check"]).assert_ok();
    let r = w.fw(&main, &["config", "check", "--staged"]);
    r.assert_fails();
    assert_eq!(
        r.out(),
        "unlisted   lib/package-lock.json (npm) is in no [[clone]]; \
         `fast-worktree config init` adds it\n1 problem in .fast-worktree.toml\n"
    );
    w.git(&main, &["add", ".fast-worktree.toml"]);
    w.fw(&main, &["config", "check", "--staged"]).assert_ok();
    // A key file on disk that is not staged is missing from the commit.
    fs::write(
        &file,
        format!("{both}[[clone]]\npath = \"ios/Pods\"\nkey = [\"ios/Podfile.lock\"]\n"),
    )
    .unwrap();
    fs::create_dir_all(main.join("ios")).unwrap();
    fs::write(main.join("ios/Podfile.lock"), "PODS: []\n").unwrap();
    w.git(&main, &["add", ".fast-worktree.toml"]);
    let r = w.fw(&main, &["config", "check"]);
    r.assert_fails();
    assert!(r.out().starts_with("untracked  clone[2]"), "{}", r.out());
    let r = w.fw(&main, &["config", "check", "--staged"]);
    r.assert_fails();
    assert!(
        r.out()
            .starts_with("missing    clone[2]: ios/Podfile.lock does not exist"),
        "{}",
        r.out()
    );
    w.git(&main, &["add", "ios/Podfile.lock"]);
    w.fw(&main, &["config", "check", "--staged"]).assert_ok();
    // A lockfile removed from the index only: its [[clone]] names a file
    // the commit does not have.
    w.git(&main, &["rm", "-q", "--cached", "lib/package-lock.json"]);
    w.fw(&main, &["config", "check"]).assert_fails();
    let r = w.fw(&main, &["config", "check", "--staged"]);
    r.assert_fails();
    assert!(
        r.out()
            .starts_with("missing    clone[1]: lib/package-lock.json does not exist"),
        "{}",
        r.out()
    );
}

#[test]
fn plan_says_where_each_target_comes_from_and_changes_nothing() {
    let w = World::new();
    let main = w.main();
    w.with_config(PODS_CONFIG);
    let listing = |p: &Path| {
        let mut v: Vec<String> = walk(p)
            .into_iter()
            .map(|p| p.display().to_string())
            .collect();
        v.sort();
        v
    };
    let before = (listing(&w.base), w.npm_log(), registered(&w));
    let r = w.fw(&main, &["plan"]);
    r.assert_ok();
    assert_eq!(
        (listing(&w.base), w.npm_log(), registered(&w)),
        before,
        "plan changed something"
    );
    let out = r.out();
    assert!(
        out.starts_with(&format!(
            "plan for a new worktree with the files of {}\n",
            main.display()
        )),
        "{out}"
    );
    assert!(
        out.contains("app (npm)\n  from  install (npm ci)\n"),
        "{out}"
    );
    assert!(
        out.contains("ios/Pods (clone)\n  from  install (pod install)\n"),
        "{out}"
    );
    if cfg!(target_os = "macos") {
        assert!(out.contains("  not   cache: no entry "), "{out}");
        assert!(
            out.contains(&format!(
                "  not   worktree {}: no ios/Pods\n",
                main.display()
            )),
            "{out}"
        );
        assert!(
            out.contains("  not   delta: no older cache entry for v20.0.0\n"),
            "{out}"
        );
    } else {
        // (a Linux file system with reflinks clones, and the cache is asked)
        assert!(
            out.contains("  not   clone: needs a file system that clones (macOS clonefile(2), Linux FICLONE)\n")
                || out.contains("  not   cache: no entry "),
            "{out}"
        );
    }

    w.fw(&main, &["add", "../wt1", "-b", "a"]).assert_ok();
    let wt1 = w.base.join("wt1");
    let r = w.fw(&main, &["plan", "../wt1"]);
    r.assert_ok();
    assert!(
        r.out()
            .contains("app (npm)\n  from  present (node_modules)\n"),
        "{}",
        r.out()
    );
    assert!(
        r.out().contains("ios/Pods (clone)\n  from  present\n"),
        "{}",
        r.out()
    );
    if cfg!(target_os = "macos") {
        let r = w.fw(&main, &["plan"]);
        assert!(r.out().contains("app (npm)\n  from  cache "), "{}", r.out());
        assert!(
            r.out().contains("ios/Pods (clone)\n  from  cache "),
            "{}",
            r.out()
        );
        let other = w.base.join("cache2");
        let r = w.fw_with(
            &main,
            &["plan"],
            &[("FAST_WORKTREE_CACHE", other.to_str().unwrap())],
        );
        assert!(
            r.out().contains(&format!(
                "app (npm)\n  from  worktree {}\n",
                wt1.join("app/node_modules").display()
            )),
            "{}",
            r.out()
        );
        assert!(
            r.out().contains(&format!(
                "  not   worktree {}: no node_modules that matches package-lock.json\n",
                main.display()
            )),
            "{}",
            r.out()
        );
        assert!(
            r.out().contains(&format!(
                "ios/Pods (clone)\n  from  worktree {} (verify after the clone)\n",
                wt1.join("ios/Pods").display()
            )),
            "{}",
            r.out()
        );
        assert!(!other.exists(), "plan made no cache");
    }
}

/// Every file and directory under `root`, but the logs.
fn walk(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.extension().is_some_and(|x| x == "log") || p.ends_with(".git") {
                continue;
            }
            if e.file_type().is_ok_and(|t| t.is_dir()) {
                stack.push(p.clone());
            }
            out.push(p);
        }
    }
    out
}

// ---- 0.3: Bundler ----

/// `ruby -v` prints the `.ruby-version` of the directory it runs in, as a
/// version manager picks one per directory; `ruby -e` prints the platform.
const FAKE_RUBY: &str = r#"#!/bin/sh
case "$1" in
  -v) cat .ruby-version 2>/dev/null || echo "ruby 3.3.6 [arm64-darwin23]" ;;
  -e) printf '%s' arm64-darwin23 ;;
  *) echo "fake ruby: unexpected $*" >&2; exit 1 ;;
esac
"#;

/// A fake Bundler. The gems go to `BUNDLE_PATH` (from the environment, else
/// from `.bundle/config`; without either, the system's, which fails):
/// `install` writes `ruby/3.3.0/installed.lock` (a copy of `Gemfile.lock`)
/// and a build log holding the project's path there, and `check` passes
/// when that copy is the Gemfile's lockfile. Every call is logged with its
/// `BUNDLE_PATH`.
const FAKE_BUNDLE: &str = r#"#!/bin/sh
BP=${BUNDLE_PATH:-$(sed -n 's/^BUNDLE_PATH: "\(.*\)"$/\1/p' .bundle/config 2>/dev/null)}
echo "$1 ${BP:-none} $(pwd -P)" >> "$FAKE_BUNDLE_LOG"
[ -n "$BP" ] || { echo "Could not find rack-3.1.8 in locally installed gems" >&2; exit 1; }
case "$1" in
  install)
    if [ -n "$FAKE_BUNDLE_FAIL" ]; then echo "bundle: simulated failure" >&2; exit 1; fi
    mkdir -p "$BP/ruby/3.3.0/gems/rack-3.1.8" "$BP/ruby/3.3.0/extensions"
    cp Gemfile.lock "$BP/ruby/3.3.0/installed.lock"
    pwd -P > "$BP/ruby/3.3.0/extensions/gem_make.out"
    ;;
  check)
    G=${BUNDLE_GEMFILE:-Gemfile}
    cmp -s "$G.lock" "$BP/ruby/3.3.0/installed.lock"; ok=$?
    # Like Bundler with a lockfile that lacks this platform: without
    # --dry-run, check adds it to the lockfile.
    [ "$2" = "--dry-run" ] || printf '  x86_64-linux\n' >> "$G.lock"
    [ $ok = 0 ] || { echo "The following gems are missing" >&2; exit 1; }
    ;;
  *) echo "fake bundle: unexpected $*" >&2; exit 1 ;;
esac
"#;

const GEMFILE_LOCK: &str = "GEM\n  remote: https://rubygems.org/\n  specs:\n    rack (3.1.8)\n\nPLATFORMS\n  arm64-darwin-23\n\nDEPENDENCIES\n  rack\n";

impl World {
    /// Put the fake `ruby` and `bundle` on `PATH`, and commit a Bundler
    /// project `shop` (and `files`) to the upstream, with the main checkout
    /// brought up to it.
    fn with_bundler(&self, files: &[(&str, &str)]) {
        write_exe(&self.base.join("bin/ruby"), FAKE_RUBY);
        write_exe(&self.base.join("bin/bundle"), FAKE_BUNDLE);
        let up = self.base.join("upstream");
        let mut all = vec![
            (
                "shop/Gemfile",
                "source \"https://rubygems.org\"\ngem \"rack\"\n",
            ),
            ("shop/Gemfile.lock", GEMFILE_LOCK),
            (
                ".gitignore",
                "node_modules/\nvendor/\n.bundle/\nshop/gems/\n",
            ),
        ];
        all.extend_from_slice(files);
        self.commit(&up, &all, "shop");
        self.git(&self.main(), &["pull", "-q", "--ff-only"]);
    }

    fn bundle_log(&self) -> String {
        fs::read_to_string(self.base.join("bundle.log")).unwrap_or_default()
    }
}

#[test]
fn bundler_gems_are_installed_then_cloned_and_checked() {
    let w = World::new();
    let main = w.main();
    w.with_bundler(&[]);
    let r = w.fw(&main, &["add", "../wt1", "-b", "a"]);
    r.assert_ok();
    let wt1 = w.base.join("wt1");
    assert!(
        r.out()
            .contains("install shop (BUNDLE_PATH=vendor/bundle bundle install, "),
        "{}",
        r.out()
    );
    let gems = |wt: &Path| wt.join("shop/vendor/bundle/ruby/3.3.0");
    assert!(gems(&wt1).join("installed.lock").is_file());
    assert!(w.bundle_log().starts_with(&format!(
        "install vendor/bundle {}\ncheck {} ",
        wt1.join("shop").display(),
        wt1.join("shop/vendor/bundle").display()
    )));
    assert_eq!(w.fw(&wt1, &["check"]).out(), "deps ok (3 projects)\n");
    status_is_clean(&w, &wt1);

    let r = w.fw(&main, &["add", "../wt2", "-b", "b"]);
    r.assert_ok();
    let wt2 = w.base.join("wt2");
    let installs = || {
        w.bundle_log()
            .lines()
            .filter(|l| l.starts_with("install "))
            .count()
    };
    if !cfg!(target_os = "macos") {
        assert!(r.out().contains("install shop ("), "{}", r.out());
        assert_eq!(installs(), 2);
        return;
    }
    let entries = w.entry_names(&w.cache, "shop__vendor__bundle");
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert!(
        r.out().contains("clone  shop from ") && r.out().contains(&entries[0]),
        "{}",
        r.out()
    );
    assert_eq!(installs(), 1, "{}", w.bundle_log());
    // Checked after the clone, with the clone's BUNDLE_PATH.
    assert!(
        w.bundle_log().contains(&format!(
            "check {} {}",
            wt2.join("shop/vendor/bundle").display(),
            wt2.join("shop/vendor/bundle").display()
        )),
        "{}",
        w.bundle_log()
    );
    // No path is rewritten: the build log still names where it was built.
    assert_eq!(
        fs::read_to_string(gems(&wt2).join("extensions/gem_make.out")).unwrap(),
        format!("{}\n", wt1.join("shop").display())
    );

    // A clone that `bundle check` turns down is thrown away: the next
    // source, else bundle install.
    let entry = w
        .cache
        .join(w.entry_dir_of("shop__vendor__bundle", &entries[0]));
    fs::remove_file(entry.join("ruby/3.3.0/installed.lock")).unwrap();
    let r = w.fw(&main, &["add", "../wt3", "-b", "c"]);
    r.assert_ok();
    assert!(
        r.out()
            .contains("note   shop: verify failed after the clone, not used"),
        "{}",
        r.out()
    );
    assert!(
        r.out().contains(&format!(
            "clone  shop from {}",
            wt1.join("shop/vendor/bundle").display()
        )),
        "{}",
        r.out()
    );
    for wt in [&wt1, &wt2] {
        fs::remove_file(gems(wt).join("installed.lock")).unwrap();
    }
    let wt3 = w.base.join("wt3");
    fs::remove_file(gems(&wt3).join("installed.lock")).unwrap();
    let r = w.fw(&main, &["add", "../wt4", "-b", "d"]);
    r.assert_ok();
    assert!(r.out().contains("install shop ("), "{}", r.out());
    assert_eq!(installs(), 2, "{}", w.bundle_log());

    // Another Ruby: neither the cache nor a worktree, installed again.
    w.commit(&main, &[("shop/.ruby-version", "ruby 3.4.1\n")], "ruby");
    let r = w.fw(&main, &["add", "../wt5", "-b", "e", "HEAD"]);
    r.assert_ok();
    assert!(r.out().contains("install shop ("), "{}", r.out());
    assert_eq!(installs(), 3, "{}", w.bundle_log());
}

impl World {
    /// `<repo>/<slug>/<name>`, relative to the cache, of an entry.
    fn entry_dir_of(&self, slug: &str, name: &str) -> PathBuf {
        let repo = fs::read_dir(&self.cache)
            .unwrap()
            .flatten()
            .find(|e| e.path().join(slug).join(name).is_dir())
            .unwrap()
            .file_name();
        Path::new(&repo).join(slug).join(name)
    }
}

#[test]
fn bundler_follows_bundle_path_from_the_projects_config() {
    let w = World::new();
    let main = w.main();
    w.with_bundler(&[(".worktreeinclude", "shop/.bundle/config\n")]);
    fs::create_dir_all(main.join("shop/.bundle")).unwrap();
    fs::write(
        main.join("shop/.bundle/config"),
        "---\nBUNDLE_PATH: \"gems\"\n",
    )
    .unwrap();
    let r = w.fw(&main, &["add", "../wt", "-b", "a"]);
    r.assert_ok();
    let wt = w.base.join("wt");
    assert!(
        r.out()
            .contains("install shop (BUNDLE_PATH=gems bundle install, "),
        "{}",
        r.out()
    );
    assert!(wt.join("shop/gems/ruby/3.3.0/installed.lock").is_file());
    assert!(!wt.join("shop/vendor").exists());
    let r = w.fw(&wt, &["plan", "."]);
    assert!(
        r.out().contains("shop (bundler)\n  from  present\n"),
        "{}",
        r.out()
    );

    // Gems outside the worktree are shared: nothing to clone, bundle check
    // decides.
    let shared = w.base.join("shared-gems");
    fs::write(
        wt.join("shop/.bundle/config"),
        format!("BUNDLE_PATH: \"{}\"\n", shared.display()),
    )
    .unwrap();
    let r = w.fw(&wt, &["install", "shop"]);
    r.assert_ok();
    assert!(
        r.out().contains("install shop (bundle install, "),
        "{}",
        r.out()
    );
    assert!(shared.join("ruby/3.3.0/installed.lock").is_file());
    let r = w.fw(&wt, &["install", "--changed", "shop"]);
    assert!(
        r.out().contains(&format!(
            "skip   shop (gems in {}, outside the worktree)",
            shared.display()
        )),
        "{}",
        r.out()
    );
    let r = w.fw(&wt, &["plan", "."]);
    assert!(
        r.out().contains(&format!(
            "shop (bundler)\n  from  present (bundle check)\n  not   clone: the gems are in {}, outside the worktree\n",
            shared.display()
        )),
        "{}",
        r.out()
    );
}

#[test]
fn config_init_and_check_know_gemfile_lock() {
    let w = World::new();
    let main = w.main();
    w.with_bundler(&[]);
    fs::write(
        main.join(".fast-worktree.toml"),
        "[[clone]]\npreset = \"npm\"\ndir = \"app\"\n[[clone]]\npreset = \"npm\"\ndir = \"lib\"\n",
    )
    .unwrap();
    let r = w.fw(&main, &["config", "check"]);
    r.assert_fails();
    assert_eq!(
        r.out(),
        "unlisted   shop/Gemfile.lock (bundler) is in no [[clone]]; \
         `fast-worktree config init` adds it\n1 problem in .fast-worktree.toml\n"
    );
    let r = w.fw(&main, &["config", "init"]);
    r.assert_ok();
    assert_eq!(
        r.out(),
        "add    [[clone]] preset = \"bundler\", dir = \"shop\"\n"
    );
    w.fw(&main, &["config", "check"]).assert_ok();
}

// ---- 0.3: [[ignore]] ----

#[test]
fn an_ignored_project_is_left_out_and_config_check_knows_why() {
    let w = World::new();
    let main = w.main();
    let up = w.base.join("upstream");
    let ignore = "[[ignore]]\ndir = \"lib\"\nreason = \"built in CI only\"\n";
    w.commit(
        &up,
        &[(".fast-worktree.toml", &format!("{HOOKS}\n{ignore}"))],
        "ignore lib",
    );
    w.git(&main, &["pull", "-q", "--ff-only"]);
    // Detected: lib is left out.
    let r = w.fw(&main, &["add", "../wt", "-b", "a"]);
    r.assert_ok();
    let wt = w.base.join("wt");
    assert!(r.out().contains("npm ci app ("), "{}", r.out());
    assert!(!r.out().contains("lib"), "{}", r.out());
    assert!(!wt.join("lib/node_modules").exists());
    assert_eq!(w.fw(&wt, &["check"]).out(), "deps ok (1 projects)\n");
    // config init lists app only, and config check is content.
    let r = w.fw(&main, &["config", "init"]);
    r.assert_ok();
    assert!(
        r.out()
            .starts_with("add    [[clone]] preset = \"npm\", dir = \"app\"\n"),
        "{}",
        r.out()
    );
    assert!(!r.out().contains("lib"), "{}", r.out());
    let r = w.fw(&main, &["config", "check"]);
    r.assert_ok();
    assert!(r.out().starts_with("config ok"), "{}", r.out());
    // An [[ignore]] of a directory without a tracked lockfile.
    let text = fs::read_to_string(main.join(".fast-worktree.toml")).unwrap();
    fs::write(
        main.join(".fast-worktree.toml"),
        format!("{text}\n[[ignore]]\ndir = \"docs\"\nreason = \"gone\"\n"),
    )
    .unwrap();
    let r = w.fw(&main, &["config", "check"]);
    r.assert_fails();
    assert_eq!(
        r.out(),
        "missing    ignore[1]: no tracked lockfile in docs\n1 problem in .fast-worktree.toml\n"
    );
    // Without a reason, nothing runs.
    fs::write(
        main.join(".fast-worktree.toml"),
        "[[ignore]]\ndir = \"lib\"\n",
    )
    .unwrap();
    let r = w.fw(&main, &["install"]);
    r.assert_fails();
    assert!(
        r.err()
            .contains("ignore[0]: `reason` is required: say why `lib` is left out"),
        "{}",
        r.err()
    );
}

// ---- 0.3: what fast-worktree may touch, and when a path counts ----

impl World {
    /// Commit `files` to the upstream and bring the main checkout up to it.
    fn publish(&self, files: &[(&str, &str)], msg: &str) {
        self.commit(&self.base.join("upstream"), files, msg);
        self.git(&self.main(), &["pull", "-q", "--ff-only"]);
    }
}

/// Every file named `name` under `root`.
fn files_named(root: &Path, name: &str) -> Vec<PathBuf> {
    walk(root)
        .into_iter()
        .filter(|p| p.file_name().is_some_and(|n| n == name))
        .collect()
}

#[test]
fn a_path_through_a_symlink_out_of_the_worktree_is_never_touched() {
    let w = World::new();
    let main = w.main();
    let outside = w.base.join("outside");
    for d in ["Pods", "Pods2"] {
        fs::create_dir_all(outside.join(d)).unwrap();
        fs::write(outside.join(d).join("important.txt"), "not ours\n").unwrap();
    }
    // A tracked symlink that leaves the worktree.
    std::os::unix::fs::symlink("../outside", w.base.join("upstream/link")).unwrap();
    w.publish(
        &[
            ("k", "1\n"),
            (
                ".fast-worktree.toml",
                "[[clone]]\npath = \"link/Pods\"\nkey = [\"k\"]\nverify = \"test -f important.txt\"\n\
                 [[clone]]\npath = \"link/Pods2\"\nkey = [\"k\"]\nverify = \"false\"\n",
            ),
        ],
        "link",
    );
    // add, install --changed (which moves away what fails verify), plan
    // and remove (which gives what passes it to the cache).
    let add = w.fw(&main, &["add", "../wt", "-b", "a"]);
    let wt = w.base.join("wt");
    let changed = w.fw(&wt, &["install", "--changed"]);
    let plan = w.fw(&wt, &["plan", "."]);
    let remove = w.fw(&main, &["remove", "../wt"]);
    for d in ["Pods", "Pods2"] {
        assert_eq!(
            fs::read_to_string(outside.join(d).join("important.txt")).unwrap(),
            "not ours\n",
            "{d}"
        );
    }
    assert!(files_named(&w.cache, "important.txt").is_empty());
    add.assert_fails();
    assert!(add.all().contains("outside the worktree"), "{}", add.all());
    changed.assert_fails();
    assert!(
        changed.err().contains("outside the worktree"),
        "{}",
        changed.err()
    );
    plan.assert_fails();
    remove.assert_ok();
    assert!(!wt.exists());
    assert!(
        remove.out().contains("note   nothing kept in the cache: "),
        "{}",
        remove.out()
    );
    let r = w.fw(&main, &["config", "check"]);
    r.assert_fails();
    assert!(
        r.out().contains(&format!(
            "invalid    clone[0]: path `link/Pods` goes through the symlink {} to {}, outside the worktree",
            main.join("link").display(),
            outside.display()
        )),
        "{}",
        r.out()
    );
    assert!(
        r.out().contains("invalid    clone[1]: path `link/Pods2`"),
        "{}",
        r.out()
    );
    // A key file and a dir through it are refused too.
    fs::write(
        main.join(".fast-worktree.toml"),
        "[[clone]]\npath = \"Pods\"\nkey = [\"link/Pods/important.txt\"]\ndir = \"link\"\n",
    )
    .unwrap();
    let r = w.fw(&main, &["config", "check"]);
    r.assert_fails();
    assert!(
        r.out()
            .contains("invalid    clone[0]: dir `link` goes through the symlink "),
        "{}",
        r.out()
    );
    assert!(
        r.out().contains(
            "invalid    clone[0]: key `link/Pods/important.txt` goes through the symlink "
        ),
        "{}",
        r.out()
    );
}

#[test]
fn a_path_that_holds_tracked_files_is_refused() {
    let w = World::new();
    let main = w.main();
    w.publish(
        &[
            ("vendor/javascript/app.js", "tracked\n"),
            (
                ".fast-worktree.toml",
                "[[clone]]\npath = \"vendor\"\nkey = [\"app/package-lock.json\"]\n\
                 install = \"mkdir -p vendor/x\"\nverify = \"test -d x\"\n",
            ),
        ],
        "vendor",
    );
    let add = w.fw(&main, &["add", "../wt", "-b", "a"]);
    let wt = w.base.join("wt");
    fs::write(wt.join("vendor/javascript/app.js"), "edited\n").unwrap();
    fs::write(wt.join("vendor/javascript/new.js"), "new\n").unwrap();
    let changed = w.fw(&wt, &["install", "--changed"]);
    assert_eq!(
        fs::read_to_string(wt.join("vendor/javascript/app.js")).unwrap(),
        "edited\n"
    );
    assert!(wt.join("vendor/javascript/new.js").is_file());
    add.assert_fails();
    changed.assert_fails();
    assert!(
        changed.err().contains("holds tracked files"),
        "{}",
        changed.err()
    );
    let r = w.fw(&main, &["config", "check"]);
    r.assert_fails();
    assert!(
        r.out().contains(
            "invalid    clone[0]: path `vendor` holds tracked files (vendor/javascript/app.js), \
             and fast-worktree moves the whole directory away"
        ),
        "{}",
        r.out()
    );
}

#[test]
fn a_bundle_path_that_holds_tracked_files_is_never_moved_away() {
    let w = World::new();
    let main = w.main();
    w.with_bundler(&[]);
    let up = w.base.join("upstream");
    // A Rails app's vendor/javascript, tracked despite `vendor/` in
    // .gitignore, and BUNDLE_PATH=vendor.
    fs::create_dir_all(up.join("shop/vendor/javascript")).unwrap();
    fs::write(up.join("shop/vendor/javascript/app.js"), "tracked\n").unwrap();
    w.git(&up, &["add", "-f", "shop/vendor/javascript/app.js"]);
    w.git(&up, &["commit", "-qm", "vendored js"]);
    w.git(&main, &["pull", "-q", "--ff-only"]);
    let env = [("BUNDLE_PATH", "vendor")];
    let r = w.fw_with(&main, &["add", "../wt", "-b", "a"], &env);
    r.assert_ok();
    assert!(
        r.out().contains("install shop (bundle install, "),
        "{}",
        r.out()
    );
    let wt = w.base.join("wt");
    let js = wt.join("shop/vendor/javascript");
    fs::write(js.join("app.js"), "tracked\nmy work\n").unwrap();
    fs::write(js.join("new.js"), "new\n").unwrap();
    // The lockfile changes: the gems are installed again where they are.
    fs::write(wt.join("shop/Gemfile.lock"), format!("{GEMFILE_LOCK}\n")).unwrap();
    let r = w.fw_with(&wt, &["install", "--changed"], &env);
    r.assert_ok();
    assert!(
        r.out().contains("install shop (bundle install, "),
        "{}",
        r.out()
    );
    assert_eq!(
        fs::read_to_string(js.join("app.js")).unwrap(),
        "tracked\nmy work\n"
    );
    assert!(js.join("new.js").is_file());
    let r = w.fw_with(&wt, &["plan", "."], &env);
    assert!(
        r.out().contains(&format!(
            "  not   clone: the gems are in {}, a directory that holds tracked files\n",
            wt.join("shop/vendor").display()
        )),
        "{}",
        r.out()
    );
}

#[test]
fn a_spare_taken_by_hook_create_keeps_a_bundle_path_with_tracked_files() {
    let w = World::new();
    let main = w.main();
    w.with_bundler(&[]);
    let up = w.base.join("upstream");
    fs::create_dir_all(up.join("shop/vendor/javascript")).unwrap();
    fs::write(up.join("shop/vendor/javascript/app.js"), "tracked\n").unwrap();
    w.git(&up, &["add", "-f", "shop/vendor/javascript/app.js"]);
    w.git(&up, &["commit", "-qm", "vendored js"]);
    w.git(&main, &["pull", "-q", "--ff-only"]);
    let env = [("BUNDLE_PATH", "vendor")];
    w.pool_size(1);
    w.fw_with(&main, &["pool", "fill"], &env).assert_ok();
    let _lock = hold_fill_lock(&w.pool_dir());
    // Upstream moves on: the spare's gems are out of date
    // (ChangedCloneOnly).
    w.commit(
        &up,
        &[("shop/Gemfile.lock", &format!("{GEMFILE_LOCK}\n"))],
        "lock",
    );
    let r = w.hook_create("pooled", &env);
    r.assert_ok();
    assert!(r.err().contains("worktree from the pool"), "{}", r.err());
    let path = PathBuf::from(last_line(&r.out()));
    w.fw_with(&path, &["wait"], &env).assert_ok();
    assert_eq!(
        fs::read_to_string(path.join("shop/vendor/javascript/app.js")).unwrap(),
        "tracked\n"
    );
    assert!(path.join("shop/vendor/ruby/3.3.0/installed.lock").is_file());
    status_is_clean(&w, &path);
}

/// `Pods` from `k`, by an install that fails half-way.
const HALF_MADE: &str = "[[clone]]\npath = \"Pods\"\nkey = [\"k\"]\n\
    install = \"mkdir -p Pods && cp k Pods/made-from && test -f ok\"\n";

#[test]
fn a_failed_install_leaves_nothing_that_counts_as_installed() {
    let w = World::new();
    let main = w.main();
    w.publish(
        &[
            ("k", "v1\n"),
            (".gitignore", "node_modules/\nPods/\n"),
            (".fast-worktree.toml", HALF_MADE),
        ],
        "pods",
    );
    let r = w.fw(&main, &["add", "../wt1", "-b", "a"]);
    r.assert_fails();
    assert!(r.out().contains("FAILED Pods:"), "{}", r.out());
    let wt1 = w.base.join("wt1");
    assert!(
        !wt1.join("Pods").exists(),
        "the half-made Pods is moved away"
    );
    // A Pods without a record of its key (made by hand, or left by an
    // install that was killed) is not installed, nor lent.
    fs::create_dir_all(wt1.join("Pods")).unwrap();
    fs::write(wt1.join("Pods/made-from"), "half\n").unwrap();
    assert_eq!(
        w.fw(&wt1, &["check"]).out(),
        "not made by fast-worktree, left as it is: Pods (clone)\ndeps ok (1 projects)\n"
    );
    let r = w.fw(&main, &["add", "../wt2", "-b", "b"]);
    r.assert_fails();
    assert!(!r.out().contains("clone  Pods from"), "{}", r.out());
    assert!(!w.base.join("wt2/Pods").exists());
    // `install` leaves it as it is; `install --changed` makes it again
    // (and fails again), and puts it back.
    let r = w.fw(&wt1, &["install"]);
    r.assert_ok();
    assert!(r.out().contains("left as it is"), "{}", r.out());
    let r = w.fw(&wt1, &["install", "--changed"]);
    r.assert_fails();
    assert!(r.out().contains("FAILED Pods:"), "{}", r.out());
    assert_eq!(
        fs::read_to_string(wt1.join("Pods/made-from")).unwrap(),
        "half\n"
    );
}

#[test]
fn install_leaves_a_directory_it_did_not_make() {
    let w = World::new();
    let main = w.main();
    // A build cache: no install, no verify. The build makes `build`.
    w.publish(
        &[
            ("k", "v1\n"),
            (".gitignore", "node_modules/\nbuild/\nPods/\n"),
            (
                ".fast-worktree.toml",
                "[[clone]]\npath = \"build\"\nkey = [\"k\"]\n\n\
                 [[clone]]\npath = \"Pods\"\nkey = [\"k\"]\n\
                 install = \"mkdir -p Pods && cp k Pods/made-from\"\n",
            ),
        ],
        "build",
    );
    fs::create_dir_all(main.join("build")).unwrap();
    fs::write(main.join("build/out.o"), "built\n").unwrap();
    fs::create_dir_all(main.join("Pods")).unwrap();
    fs::write(main.join("Pods/mine"), "by hand\n").unwrap();
    let r = w.fw(&main, &["install"]);
    r.assert_ok();
    // Both are still there, as they were.
    assert_eq!(
        fs::read_to_string(main.join("build/out.o")).unwrap(),
        "built\n"
    );
    assert_eq!(
        fs::read_to_string(main.join("Pods/mine")).unwrap(),
        "by hand\n"
    );
    assert!(
        r.out().contains(
            "skip   build (no record of its key: not made by fast-worktree, left as it is"
        ),
        "{}",
        r.out()
    );
    assert!(
        r.out().contains("skip   Pods (no record of its key"),
        "{}",
        r.out()
    );
    // `check` does not send anyone to `install` for them.
    let r = w.fw(&main, &["check"]);
    assert!(!r.out().contains("missing deps"), "{}", r.out());
    assert!(
        r.out()
            .contains("not made by fast-worktree, left as it is: build (clone)\n"),
        "{}",
        r.out()
    );
    assert!(
        r.out()
            .contains("not made by fast-worktree, left as it is: Pods (clone)\n"),
        "{}",
        r.out()
    );
    assert_eq!(w.fw(&main, &["check", "--quiet"]).out(), "");
    let r = w.fw(&main, &["plan", "."]);
    r.assert_ok();
    assert!(
        r.out().contains("build (clone)\n  from  present (no record of its key: not made by fast-worktree, left as it is)\n"),
        "{}",
        r.out()
    );
    // `--changed` makes them again, but only what something can replace:
    // nothing makes `build`, so it stays.
    let r = w.fw(&main, &["install", "--changed"]);
    r.assert_ok();
    assert!(
        r.out().contains(
            "note   build: no record of its key, but nothing to clone it from and no install to make it again: left as it is"
        ),
        "{}",
        r.out()
    );
    assert_eq!(
        fs::read_to_string(main.join("build/out.o")).unwrap(),
        "built\n"
    );
    assert!(
        r.out()
            .contains("note   Pods: no record of its key, made again"),
        "{}",
        r.out()
    );
    assert_eq!(
        fs::read_to_string(main.join("Pods/made-from")).unwrap(),
        "v1\n"
    );
    assert!(!main.join("Pods/mine").exists());
    // One that fast-worktree made from other key files is made again
    // without `--changed`, but only when something replaces it.
    fs::write(
        main.join("build/.fast-worktree-key"),
        "0000000000000000-00000000\n",
    )
    .unwrap();
    let r = w.fw(&main, &["install"]);
    r.assert_ok();
    assert!(
        r.out()
            .contains("note   build: its key changed, but nothing to clone it from"),
        "{}",
        r.out()
    );
    assert_eq!(
        fs::read_to_string(main.join("build/out.o")).unwrap(),
        "built\n"
    );
    let r = w.fw(&main, &["plan", "."]);
    assert!(
        r.out()
            .contains("  from  nothing (no install): the one there is left as it is\n"),
        "{}",
        r.out()
    );
}

#[test]
fn a_worktree_whose_path_was_made_from_other_key_files_lends_nothing() {
    let w = World::new();
    let main = w.main();
    w.publish(
        &[
            ("k", "v1\n"),
            (".gitignore", "node_modules/\nPods/\n"),
            (
                ".fast-worktree.toml",
                "[[clone]]\npath = \"Pods\"\nkey = [\"k\"]\ninstall = \"mkdir -p Pods && cp k Pods/made-from\"\n",
            ),
        ],
        "pods",
    );
    w.fw(&main, &["add", "../wtc", "-b", "c"]).assert_ok();
    let wtc = w.base.join("wtc");
    assert_eq!(
        fs::read_to_string(wtc.join("Pods/made-from")).unwrap(),
        "v1\n"
    );
    // wtc moves on to v2 and installs nothing: its Pods are v1's.
    w.commit(&wtc, &[("k", "v2\n")], "v2");
    let other = w.base.join("cache2");
    let r = w.fw_with(
        &main,
        &["add", "../wtd", "-b", "d", "c"],
        &[("FAST_WORKTREE_CACHE", other.to_str().unwrap())],
    );
    r.assert_ok();
    assert!(!r.out().contains("clone  Pods from"), "{}", r.out());
    assert_eq!(
        fs::read_to_string(w.base.join("wtd/Pods/made-from")).unwrap(),
        "v2\n"
    );
    let r = w.fw_with(
        &w.base.join("wtd"),
        &["plan"],
        &[(
            "FAST_WORKTREE_CACHE",
            w.base.join("cache3").to_str().unwrap(),
        )],
    );
    if cfg!(target_os = "macos") {
        assert!(
            r.out().contains(&format!(
                "  not   worktree {}: its Pods was made from other key files or tools\n",
                wtc.display()
            )),
            "{}",
            r.out()
        );
    }
}

#[test]
fn bundle_check_never_writes_gemfile_lock() {
    let w = World::new();
    let main = w.main();
    w.with_bundler(&[]);
    let lock = |wt: &Path| fs::read_to_string(wt.join("shop/Gemfile.lock")).unwrap();
    w.fw(&main, &["add", "../wt1", "-b", "a"]).assert_ok();
    let wt1 = w.base.join("wt1");
    assert_eq!(lock(&wt1), GEMFILE_LOCK);
    status_is_clean(&w, &wt1);
    // A worktree without a record of its gems' key is a source when
    // `bundle check` passes there: it runs there, and writes nothing.
    fs::remove_file(wt1.join("shop/vendor/bundle/.fast-worktree-key")).unwrap();
    let cache2 = w.base.join("cache2");
    let cache2 = [("FAST_WORKTREE_CACHE", cache2.to_str().unwrap())];
    let r = w.fw_with(&main, &["plan"], &cache2);
    r.assert_ok();
    if cfg!(target_os = "macos") {
        assert!(
            r.out().contains(&format!(
                "shop (bundler)\n  from  worktree {} (verify after the clone)\n",
                wt1.join("shop/vendor/bundle").display()
            )),
            "{}",
            r.out()
        );
    }
    w.fw_with(&main, &["add", "../wt2", "-b", "b"], &cache2)
        .assert_ok();
    let wt2 = w.base.join("wt2");
    for wt in [&main, &wt1, &wt2] {
        assert_eq!(lock(wt), GEMFILE_LOCK, "{}", wt.display());
    }
    status_is_clean(&w, &wt1);
    status_is_clean(&w, &wt2);
    // `plan` runs no check in a cache entry: the clone is checked.
    let r = w.fw(&main, &["plan"]);
    r.assert_ok();
    if cfg!(target_os = "macos") {
        assert!(
            r.out().contains("shop (bundler)\n  from  cache ")
                && r.out().contains(" (verify after the clone)\n"),
            "{}",
            r.out()
        );
    }
    let in_cache: Vec<String> = w
        .bundle_log()
        .lines()
        .filter(|l| l.contains(&w.cache.display().to_string()))
        .map(String::from)
        .collect();
    assert!(in_cache.is_empty(), "{in_cache:?}");
    // Gems outside the worktree: the check in the project writes nothing
    // either.
    let shared = w.base.join("shared-gems");
    fs::create_dir_all(wt1.join("shop/.bundle")).unwrap();
    fs::write(
        wt1.join("shop/.bundle/config"),
        format!("BUNDLE_PATH: \"{}\"\n", shared.display()),
    )
    .unwrap();
    w.fw(&wt1, &["install", "shop"]).assert_ok();
    w.fw(&wt1, &["plan", "."]).assert_ok();
    w.fw(&wt1, &["install", "--changed", "shop"]).assert_ok();
    assert_eq!(lock(&wt1), GEMFILE_LOCK);
}

#[test]
fn the_post_checkout_hook_clones_nothing_for_a_config_it_cannot_read() {
    let w = World::new();
    let main = w.main();
    // The cache and wt1 have app's and lib's node_modules.
    w.fw(&main, &["add", "../wt1", "-b", "a"]).assert_ok();
    std::os::unix::fs::symlink(
        env!("CARGO_BIN_EXE_fast-worktree"),
        w.base.join("bin/fast-worktree"),
    )
    .unwrap();
    write_exe(
        &main.join(".git/hooks/post-checkout"),
        "#!/bin/sh\nfast-worktree check --post-checkout \"$@\" || true\n",
    );
    w.commit(&main, &[(".fast-worktree.toml", "[[clone]\n")], "broken");
    let r = w.git_run(
        &main,
        &["worktree", "add", "../wt2", "-b", "y", "HEAD"],
        &[],
    );
    r.assert_ok();
    assert!(
        r.all().contains("fast-worktree: .fast-worktree.toml: "),
        "{}",
        r.all()
    );
    let wt2 = w.base.join("wt2");
    assert!(!wt2.join("app/node_modules").exists());
    assert!(!wt2.join("lib/node_modules").exists());
}

#[test]
fn config_check_reports_mistakes_outside_clone_and_untracked_key_files() {
    let w = World::new();
    let main = w.main();
    let check = |text: &str| {
        fs::write(main.join(".fast-worktree.toml"), text).unwrap();
        w.fw(&main, &["config", "check"])
    };
    for (text, says) in [
        (
            "[[clones]]\npreset = \"npm\"\ndir = \"app\"\n",
            "invalid    unknown key `clones`\n",
        ),
        (
            "[[Clone]]\npreset = \"npm\"\ndir = \"app\"\n",
            "invalid    unknown key `Clone`\n",
        ),
        (
            "[[ignore]]\ndir = \"lib\"\n",
            "invalid    ignore[0]: `reason` is required",
        ),
        ("[pool]\nsize = \"two\"\n", "invalid    "),
    ] {
        let r = check(text);
        r.assert_fails();
        assert!(r.out().contains(says), "{text}: {}", r.out());
    }
    // A key file that is here, but ignored by git.
    fs::write(main.join("app/.npmrc"), "x\n").unwrap();
    fs::write(main.join(".git/info/exclude"), "app/.npmrc\n").unwrap();
    let r = check(
        "[[clone]]\npreset = \"npm\"\ndir = \"app\"\nkey = [\"app/package-lock.json\", \"app/.npmrc\"]\n\
         [[clone]]\npreset = \"npm\"\ndir = \"lib\"\n",
    );
    r.assert_fails();
    assert_eq!(
        r.out(),
        "untracked  clone[0]: app/.npmrc is not tracked by git, so another worktree has its own or none\n\
         1 problem in .fast-worktree.toml\n"
    );
}

#[test]
fn config_init_adds_nothing_next_to_an_entry_that_does_not_resolve() {
    let w = World::new();
    let main = w.main();
    let text = "[[clone]]\npreset = \"npm\"\ndir = \"app\"\npath = \"app/vendor\"\n";
    fs::write(main.join(".fast-worktree.toml"), text).unwrap();
    let r = w.fw(&main, &["config", "init"]);
    r.assert_fails();
    assert!(
        r.err().contains("clone[0]: path `app/vendor`") && r.err().contains("nothing was added"),
        "{}",
        r.err()
    );
    assert_eq!(
        fs::read_to_string(main.join(".fast-worktree.toml")).unwrap(),
        text
    );
}

#[test]
fn remove_goes_on_without_a_config_it_cannot_read() {
    let w = World::new();
    let main = w.main();
    w.fw(&main, &["add", "../wt", "-b", "a"]).assert_ok();
    let wt = w.base.join("wt");
    w.commit(&wt, &[(".fast-worktree.toml", "[[clone]\n")], "broken");
    // Its checks still refuse.
    fs::write(wt.join("notes.txt"), "wip").unwrap();
    let r = w.fw(&main, &["remove", "../wt"]);
    r.assert_fails();
    assert!(
        r.err().contains("uncommitted or untracked changes"),
        "{}",
        r.err()
    );
    assert!(wt.join("notes.txt").is_file());
    fs::remove_file(wt.join("notes.txt")).unwrap();
    let r = w.fw(&main, &["remove", "../wt"]);
    r.assert_ok();
    assert!(!wt.exists());
    // It says that no pre_remove hook ran, and which file it could not read.
    let said = |r: &Run, wt: &Path| {
        let said = format!(
            "fast-worktree: NO pre_remove hook was run: cannot read {}, ",
            wt.join(".fast-worktree.toml").display()
        );
        assert!(r.err().contains(&said), "{}", r.err());
    };
    said(&r, &wt);
    // hook remove does the same.
    let hooked = w.hook_worktree("broken");
    w.commit(&hooked, &[(".fast-worktree.toml", "[[clone]\n")], "broken");
    let r = w.hook_remove(&hooked);
    r.assert_ok();
    assert!(!hooked.exists());
    said(&r, &hooked);
    assert!(!w.hook_log().contains("pre_remove"), "{}", w.hook_log());
}

#[test]
fn what_fails_after_the_install_leaves_nothing_installed() {
    let w = World::new();
    let main = w.main();
    w.publish(
        &[
            ("k", "v1\n"),
            (".gitignore", "node_modules/\nPods/\n"),
            (
                ".fast-worktree.toml",
                "[[clone]]\npath = \"Pods\"\nkey = [\"k\"]\ninstall = \"mkdir -p Pods && cp k Pods/made-from\"\n\
                 after = [\"exit 3\"]\n",
            ),
        ],
        "after fails",
    );
    let r = w.fw(&main, &["add", "../wt", "-b", "a"]);
    r.assert_fails();
    assert!(r.out().contains("`exit 3` failed"), "{}", r.out());
    let wt = w.base.join("wt");
    assert!(!wt.join("Pods").exists());
    let r = w.fw(&main, &["add", "../wt2", "-b", "b"]);
    r.assert_fails();
    assert!(!r.out().contains("clone  Pods from"), "{}", r.out());
}

#[test]
fn a_dart_verify_that_fails_leaves_no_record() {
    let w = World::new();
    let main = w.main();
    write_exe(&w.base.join("bin/dart"), FAKE_PUB);
    w.publish(
        &[
            ("mobile/pubspec.yaml", "name: mobile\n"),
            ("mobile/pubspec.lock", "packages: {}\n"),
            (".gitignore", "node_modules/\n.dart_tool/\n"),
            (
                ".fast-worktree.toml",
                "[[clone]]\npreset = \"dart\"\ndir = \"mobile\"\nverify = \"test -f nothing\"\n",
            ),
        ],
        "dart",
    );
    let r = w.fw(&main, &["add", "../wt", "-b", "a"]);
    r.assert_fails();
    assert!(
        r.out().contains("verify failed after the install"),
        "{}",
        r.out()
    );
    let wt = w.base.join("wt");
    assert!(!wt.join("mobile/.dart_tool").exists());
    let r = w.fw(&wt, &["install", "--changed"]);
    r.assert_fails();
    assert!(!r.out().contains("up to date"), "{}", r.out());
}

#[test]
fn nothing_goes_to_the_cache_until_the_worktree_is_surely_going() {
    if is_root() {
        return;
    }
    let w = World::new();
    let main = w.main();
    // A pre_remove hook that leaves the worktree where it is.
    let config = format!(
        "{BUILD_CONFIG}\n[[pre_remove]]\nrun = 'chmod a-w \"$(dirname \"$FAST_WORKTREE_PATH\")\"'\n"
    );
    w.publish(
        &[
            (".fast-worktree.toml", &config),
            (".gitignore", "node_modules/\napp/build/\n"),
        ],
        "build",
    );
    w.fw(&main, &["add", "../wts/wt", "-b", "a"]).assert_ok();
    let wts = w.base.join("wts");
    let wt = wts.join("wt");
    fs::create_dir_all(wt.join("app/build")).unwrap();
    fs::write(wt.join("app/build/out.txt"), "built\n").unwrap();
    let r = w.fw(&main, &["remove", "../wts/wt"]);
    fs::set_permissions(&wts, fs::Permissions::from_mode(0o755)).unwrap();
    r.assert_fails();
    assert!(r.err().contains("could not be moved away"), "{}", r.err());
    assert!(
        wt.join("app/build/out.txt").is_file(),
        "the build stays with the worktree"
    );
    assert!(w.entry_names(&w.cache, "app__build").is_empty());

    // hook remove, the same.
    let hooked = w.hook_worktree("stays");
    fs::create_dir_all(hooked.join("app/build")).unwrap();
    fs::write(hooked.join("app/build/out.txt"), "built\n").unwrap();
    let r = w.hook_remove(&hooked);
    fs::set_permissions(hooked.parent().unwrap(), fs::Permissions::from_mode(0o755)).unwrap();
    r.assert_fails();
    assert!(hooked.join("app/build/out.txt").is_file());
    assert!(w.entry_names(&w.cache, "app__build").is_empty());
}

#[test]
fn plan_runs_no_verify_in_a_cache_entry() {
    let w = World::new();
    let main = w.main();
    // verify says where it runs.
    w.with_config(&PODS_CONFIG.replace(
        "verify = \"test -f Manifest.lock\"",
        "verify = 'echo \"verify $(pwd -P)\" >> \"$HOOK_LOG\"; test -f Manifest.lock'",
    ));
    w.fw(&main, &["add", "../wt1", "-b", "a"]).assert_ok();
    let before = w.hook_log();
    let r = w.fw(&main, &["plan"]);
    r.assert_ok();
    let ran: Vec<String> = w.hook_log()[before.len()..]
        .lines()
        .filter(|l| l.starts_with("verify "))
        .map(String::from)
        .collect();
    assert!(ran.is_empty(), "{ran:?}");
    if cfg!(target_os = "macos") {
        let entries = w.entry_names(&w.cache, "ios__Pods");
        assert_eq!(entries.len(), 1, "{entries:?}");
        assert!(
            r.out().contains(&format!(
                "ios/Pods (clone)\n  from  cache {} (verify after the clone)\n",
                w.cache
                    .join(w.entry_dir_of("ios__Pods", &entries[0]))
                    .display()
            )),
            "{}",
            r.out()
        );
        // install clones it, then verifies it in the clone.
        w.fw(&main, &["add", "../wt2", "-b", "b"]).assert_ok();
        let wt2 = w.base.join("wt2");
        assert!(
            w.hook_log()
                .contains(&format!("verify {}\n", wt2.join("ios/Pods").display())),
            "{}",
            w.hook_log()
        );
    }
}

fn registration_child(
    w: &World,
    dest: &Path,
    branch: &str,
    extra: &[(&str, &str)],
) -> std::process::Child {
    let mut command = Command::new(env!("CARGO_BIN_EXE_fast-worktree"));
    w.env(&mut command);
    command
        .current_dir(w.main())
        .args(["add", dest.to_str().unwrap(), "-b", branch, "HEAD"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    for (key, value) in extra {
        command.env(key, value);
    }
    command.spawn().unwrap()
}

#[test]
fn registration_readers_wait_for_complete_commondir() {
    let w = World::new();
    fs::write(w.main().join(".fast-worktree.toml"), "").unwrap();
    let barrier = w.base.join("registration-barrier");
    fs::create_dir(&barrier).unwrap();
    write_exe(
        &w.base.join("bin/git"),
        r#"#!/bin/sh
case " $* " in
  *" worktree add "*)
    if [ -n "$REGISTRATION_BARRIER" ]; then
      /usr/bin/git "$@" || exit $?
      common=$(/usr/bin/git rev-parse --path-format=absolute --git-common-dir)
      admin="$common/worktrees/first/commondir"
      cp "$admin" "$REGISTRATION_BARRIER/original"
      : > "$admin"
      : > "$REGISTRATION_BARRIER/entered"
      i=0
      while [ ! -f "$REGISTRATION_BARRIER/release" ]; do
        i=$((i+1)); [ "$i" -le 200 ] || exit 90
        sleep 0.05
      done
      cat "$REGISTRATION_BARRIER/original" > "$admin"
      exit 0
    fi
    ;;
esac
exec /usr/bin/git "$@"
"#,
    );
    let first = registration_child(
        &w,
        &w.base.join("first"),
        "first",
        &[("REGISTRATION_BARRIER", barrier.to_str().unwrap())],
    );
    wait_until("incomplete registration", || {
        barrier.join("entered").exists()
    });
    let mut second = registration_child(&w, &w.base.join("second"), "second", &[]);
    // Without the repository lock the second process reads the empty file
    // immediately and exits with Git's 'failed to read .../commondir'.
    std::thread::sleep(std::time::Duration::from_millis(250));
    let waiting = second.try_wait().unwrap().is_none();
    fs::write(barrier.join("release"), "").unwrap();
    Run(first.wait_with_output().unwrap()).assert_ok();
    Run(second.wait_with_output().unwrap()).assert_ok();
    assert!(waiting, "a reader must wait for registration to finish");
}

#[test]
fn registration_native_hooks_hold_the_lock_and_standard_check_returns() {
    let w = World::new();
    fs::write(w.main().join(".fast-worktree.toml"), "").unwrap();
    let barrier = w.base.join("hook-barrier");
    fs::create_dir(&barrier).unwrap();
    let custom_hooks = w.base.join("custom-hooks");
    w.git(
        &w.main(),
        &["config", "core.hooksPath", custom_hooks.to_str().unwrap()],
    );
    write_exe(
        &custom_hooks.join("post-checkout"),
        r#"#!/bin/sh
"$FASTWT_BIN" check --post-checkout "$1" "$2" "$3" || exit $?
git worktree list --porcelain >/dev/null || exit $?
printf '%s\n' "$1 $2 $3" >> "$HOOK_BARRIER/arguments"
case "$PWD" in
  */slow)
    : > "$HOOK_BARRIER/entered"
    i=0
    while [ ! -f "$HOOK_BARRIER/release" ]; do
      i=$((i+1)); [ "$i" -le 200 ] || exit 90
      sleep 0.05
    done
    ;;
esac
"#,
    );
    let extra = [
        ("FASTWT_BIN", env!("CARGO_BIN_EXE_fast-worktree")),
        ("HOOK_BARRIER", barrier.to_str().unwrap()),
    ];
    let slow = registration_child(&w, &w.base.join("slow"), "slow", &extra);
    wait_until("nested post-checkout hook", || {
        barrier.join("entered").exists()
    });
    let mut fast = registration_child(&w, &w.base.join("fast"), "fast", &extra);
    std::thread::sleep(std::time::Duration::from_millis(250));
    let waiting = fast.try_wait().unwrap().is_none();
    fs::write(barrier.join("release"), "").unwrap();
    Run(slow.wait_with_output().unwrap()).assert_ok();
    Run(fast.wait_with_output().unwrap()).assert_ok();
    assert!(waiting, "another add must wait while the native hook runs");
    let head = w.git(&w.main(), &["rev-parse", "HEAD"]);
    let head = head.trim();
    let expected = format!("{} {head} 1", "0".repeat(head.len()));
    let arguments = fs::read_to_string(barrier.join("arguments")).unwrap();
    assert_eq!(
        arguments.lines().collect::<Vec<_>>(),
        vec![expected.as_str(), expected.as_str()]
    );
}

#[test]
fn registration_post_checkout_failure_preserves_the_registered_worktree() {
    let w = World::new();
    write_exe(
        &w.main().join(".git/hooks/post-checkout"),
        "#!/bin/sh\necho registration-hook-failure >&2\nexit 7\n",
    );
    let destination = w.base.join("hook-failure");
    let result = w.fw(
        &w.main(),
        &[
            "add",
            destination.to_str().unwrap(),
            "-b",
            "hook-failure",
            "HEAD",
        ],
    );
    assert!(!result.ok());
    assert!(
        result.err().contains("registration-hook-failure"),
        "{}",
        result.err()
    );
    assert!(result.err().contains("exit status: 7"), "{}", result.err());
    assert!(destination.join(".git").is_file());
    assert!(w
        .git(&w.main(), &["worktree", "list", "--porcelain"])
        .contains(destination.to_str().unwrap()));
}

#[test]
fn registration_post_checkout_uses_sha256_null_oid() {
    let w = World::new();
    let repository = w.base.join("sha256");
    fs::create_dir(&repository).unwrap();
    w.git(&repository, &["init", "-q", "--object-format=sha256"]);
    w.git(
        &repository,
        &["commit", "-q", "--allow-empty", "-m", "initial"],
    );
    write_exe(
        &repository.join(".git/hooks/post-checkout"),
        "#!/bin/sh\nprintf '%s\\n' \"$1 $2 $3\" > \"$HOOK_LOG\"\n",
    );
    let destination = w.base.join("sha256-worktree");
    w.fw(
        &repository,
        &[
            "add",
            destination.to_str().unwrap(),
            "-b",
            "sha256-worktree",
            "HEAD",
        ],
    )
    .assert_ok();
    let head = w.git(&repository, &["rev-parse", "HEAD"]);
    assert_eq!(head.trim().len(), 64);
    assert_eq!(
        w.hook_log().trim(),
        format!("{} {} 1", "0".repeat(64), head.trim())
    );
}

#[test]
fn registration_reference_hooks_are_preserved_and_metadata_reentry_fails_fast() {
    let w = World::new();
    fs::write(w.main().join(".fast-worktree.toml"), "").unwrap();
    let nested = w.base.join("nested");
    let result_file = w.base.join("nested-output");
    write_exe(
        &w.main().join(".git/hooks/reference-transaction"),
        r#"#!/bin/sh
printf '%s\n' "$1" >> "$HOOK_LOG"
cat >/dev/null
[ "$1" = prepared ] || exit 0
"$FASTWT_BIN" add "$NESTED_DEST" -b nested HEAD > "$NESTED_OUTPUT" 2>&1 &
child=$!
i=0
while kill -0 "$child" 2>/dev/null; do
  i=$((i+1))
  if [ "$i" -gt 100 ]; then
    kill "$child"
    wait "$child"
    echo 'nested operation hung' >&2
    exit 91
  fi
  sleep 0.02
done
wait "$child"
status=$?
[ "$status" -ne 0 ] || exit 92
grep 'recursive Git metadata operation' "$NESTED_OUTPUT" >/dev/null || exit 93
"#,
    );
    let extra = [
        ("FASTWT_BIN", env!("CARGO_BIN_EXE_fast-worktree")),
        ("NESTED_DEST", nested.to_str().unwrap()),
        ("NESTED_OUTPUT", result_file.to_str().unwrap()),
    ];
    Run(
        registration_child(&w, &w.base.join("outer"), "outer", &extra)
            .wait_with_output()
            .unwrap(),
    )
    .assert_ok();
    let log = w.hook_log();
    assert!(
        log.contains("prepared"),
        "native reference-transaction hook must run"
    );
    assert!(
        log.contains("committed"),
        "native reference transaction must finish"
    );
    assert!(fs::read_to_string(result_file)
        .unwrap()
        .contains("recursive Git metadata operation"));
    assert!(!nested.exists());
}

#[test]
fn registration_stale_owner_marker_never_bypasses_an_available_lock() {
    let w = World::new();
    let common = w.main().join(".git").canonicalize().unwrap();
    Run(registration_child(
        &w,
        &w.base.join("stale"),
        "stale",
        &[("FAST_WORKTREE_REGISTRATION_OWNER", common.to_str().unwrap())],
    )
    .wait_with_output()
    .unwrap())
    .assert_ok();
}

#[test]
fn registration_preserves_native_sparse_checkout() {
    let w = World::new();
    w.git(&w.main(), &["sparse-checkout", "init", "--cone"]);
    w.git(&w.main(), &["sparse-checkout", "set", "app"]);
    let destination = w.base.join("sparse");
    w.fw(
        &w.main(),
        &["add", destination.to_str().unwrap(), "-b", "sparse", "HEAD"],
    )
    .assert_ok();
    assert!(destination.join("app/package.json").is_file());
    assert!(!destination.join("lib/package.json").exists());
    assert_eq!(
        w.git(&destination, &["sparse-checkout", "list"]).trim(),
        "app"
    );
}

#[test]
fn registration_preserves_native_submodule_checkout() {
    let w = World::new();
    let upstream = w.base.join("submodule-upstream");
    fs::create_dir(&upstream).unwrap();
    w.git(&upstream, &["init", "-q"]);
    w.commit(&upstream, &[("submodule.txt", "content")], "submodule");
    w.git(
        &w.main(),
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            upstream.to_str().unwrap(),
            "sub",
        ],
    );
    w.git(&w.main(), &["commit", "-q", "-m", "add submodule"]);
    let destination = w.base.join("with-submodule");
    w.fw(
        &w.main(),
        &[
            "add",
            destination.to_str().unwrap(),
            "-b",
            "with-submodule",
            "HEAD",
        ],
    )
    .assert_ok();
    assert!(destination.join(".gitmodules").is_file());
    assert!(w
        .git(&destination, &["ls-files", "--stage", "sub"])
        .starts_with("160000 "));
    // Native worktree add creates the gitlink, without initializing a
    // second checkout of the submodule or changing the main checkout.
    assert!(!destination.join("sub/.git").exists());
    assert!(w.main().join("sub/submodule.txt").is_file());
    let refuses = || {
        let removed = w.fw(&w.main(), &["remove", destination.to_str().unwrap()]);
        removed.assert_fails();
        assert!(
            removed.err().contains("worktree has submodules"),
            "{}",
            removed.err()
        );
        assert!(destination.join(".gitmodules").is_file());
    };
    refuses();
    #[cfg(target_os = "macos")]
    {
        // An older Git may not expose the helper. Its public status command
        // still decides the refusal.
        write_exe(
            &w.base.join("bin/git"),
            r#"#!/bin/sh
case "$3" in
  submodule--helper) exit 129 ;;
  submodule) echo "-abc sub"; exit 0 ;;
esac
exec /usr/bin/git "$@"
"#,
        );
        refuses();
    }
}

#[test]
fn registration_pool_existing_branch_switch_holds_the_repository_lock() {
    let w = World::new();
    w.pool_size(1);
    w.fw(&w.main(), &["pool", "fill"]).assert_ok();
    let _fill = hold_fill_lock(&w.pool_dir());
    w.git(&w.main(), &["branch", "worktree-existing"]);
    let nested = w.base.join("nested-switch");
    let nested_output = w.base.join("nested-switch-output");
    write_exe(
        &w.base.join("bin/git"),
        r#"#!/bin/sh
case " $* " in
  *" switch -q worktree-existing "*)
    # A nested metadata call proves both the marker and the actual lock
    # are held during the existing-branch switch, including its hooks.
    "$FASTWT_BIN" add "$NESTED_DEST" -b nested-switch HEAD > "$NESTED_OUTPUT" 2>&1
    [ "$?" -ne 0 ] || exit 91
    grep 'recursive Git metadata operation' "$NESTED_OUTPUT" >/dev/null || exit 92
    ;;
esac
exec /usr/bin/git "$@"
"#,
    );
    let result = w.hook_create(
        "existing",
        &[
            ("FASTWT_BIN", env!("CARGO_BIN_EXE_fast-worktree")),
            ("NESTED_DEST", nested.to_str().unwrap()),
            ("NESTED_OUTPUT", nested_output.to_str().unwrap()),
        ],
    );
    result.assert_ok();
    assert!(
        result.err().contains("worktree from the pool"),
        "{}",
        result.err()
    );
    assert!(
        !result.err().contains("git switch failed in the spare"),
        "{}",
        result.err()
    );
    let destination = PathBuf::from(last_line(&result.out()));
    assert_eq!(
        w.git(&destination, &["branch", "--show-current"]).trim(),
        "worktree-existing"
    );
    assert!(!nested.exists());
    assert!(fs::read_to_string(nested_output)
        .unwrap()
        .contains("recursive Git metadata operation"));
}

// ---- what is deleted without a command: spares and kept refs ----

impl World {
    /// Make the walks that are spaced out by an hour due again.
    fn forget_stamps(&self) {
        let _ = fs::remove_file(self.cache.join(".retention-stamp"));
        for e in fs::read_dir(&self.cache).into_iter().flatten().flatten() {
            let _ = fs::remove_file(e.path().join(".retention-stamp"));
        }
    }

    fn pool_registrations(&self) -> usize {
        self.git(&self.main(), &["worktree", "list", "--porcelain"])
            .matches("locked fast-worktree pool")
            .count()
    }
}

#[test]
fn spares_beyond_a_lowered_pool_size_are_discarded_by_the_next_command() {
    let w = World::new();
    let main = w.main();
    w.pool_size(3);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    let mut before = w.spares();
    before.sort();
    assert_eq!((before.len(), w.pool_registrations()), (3, 3));
    // Lowered: the next command (a fill, which then has nothing to make)
    // discards the oldest, files and registration.
    w.pool_size(1);
    let r = w.fw(&main, &["pool", "fill"]);
    r.assert_ok();
    assert!(r.out().contains("fill  done: 1 of 1 ready"), "{}", r.all());
    assert_eq!(w.spares(), vec![before[2].clone()], "the newest stays");
    assert_eq!(w.pool_registrations(), 1);
    // Turned off: none is left, whatever the command.
    w.pool_size(0);
    let _held = hold_fill_lock(&w.pool_dir());
    w.fw(&main, &["add", "../wt", "-b", "feat"]).assert_ok();
    assert_eq!(w.spares(), Vec::<PathBuf>::new());
    assert_eq!(w.pool_registrations(), 0);
    // A settings file that cannot be read is not "off".
    let w = World::new();
    let main = w.main();
    w.pool_size(1);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    fs::write(
        w.home().join(".config/fast-worktree/config.toml"),
        "[pool\n",
    )
    .unwrap();
    let _ = w.fw(&main, &["add", "../wt", "-b", "feat"]);
    assert_eq!(w.spares().len(), 1);
}

/// As when no command ran for 8 days in the repository whose directory
/// of the cache is `repo`.
fn unused_for_8_days(repo: &Path) {
    let then = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        - 8 * 86_400;
    for p in [repo.join(".main"), repo.join("pool")] {
        let ok = Command::new("perl")
            .args(["-e", "utime($ARGV[0], $ARGV[0], $ARGV[1]) or exit 1"])
            .arg(then.to_string())
            .arg(&p)
            .status()
            .unwrap()
            .success();
        assert!(ok, "could not age {}", p.display());
    }
}

#[test]
fn the_spares_of_a_repository_that_is_gone_are_removed_by_a_command_elsewhere() {
    let w = World::new();
    let main = w.main();
    w.pool_size(1);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    let spare = w.spares().pop().unwrap();
    let repo = w.pool_dir().parent().unwrap().to_path_buf();
    assert!(spare.join("app/node_modules").is_dir());
    // Another repository, whose commands make the walks from now on.
    w.git(&w.base, &["clone", "-q", "upstream", "second"]);
    let second = w.base.join("second");
    w.pool_size(0);
    w.forget_stamps();
    w.fw(&second, &["add", "../second-a", "-b", "a"])
        .assert_ok();
    assert!(spare.is_dir(), "its repository is there");
    // The first repository is deleted. That alone changes nothing: it was
    // in use a moment ago, and may be back.
    fs::remove_dir_all(&main).unwrap();
    w.forget_stamps();
    w.fw(&second, &["add", "../second-b", "-b", "b"])
        .assert_ok();
    std::thread::sleep(Duration::from_millis(1_000));
    assert!(spare.is_dir(), "used this week");
    // A week without a command of it, and it goes whole.
    unused_for_8_days(&repo);
    w.forget_stamps();
    w.fw(&second, &["add", "../second-c", "-b", "c"])
        .assert_ok();
    wait_until("the gone repository's cache directory", || !repo.exists());
    assert!(!spare.exists());
}

#[test]
fn the_spares_of_a_repository_that_is_not_used_are_discarded_and_unregistered() {
    let w = World::new();
    let main = w.main();
    w.pool_size(2);
    w.fw(&main, &["pool", "fill"]).assert_ok();
    let repo = w.pool_dir().parent().unwrap().to_path_buf();
    assert_eq!((w.spares().len(), w.pool_registrations()), (2, 2));
    // Another repository makes the walks; the first is there, unused.
    w.git(&w.base, &["clone", "-q", "upstream", "second"]);
    let second = w.base.join("second");
    w.pool_size(0);
    w.forget_stamps();
    w.fw(&second, &["add", "../second-a", "-b", "a"])
        .assert_ok();
    std::thread::sleep(Duration::from_millis(1_000));
    assert_eq!((w.spares().len(), w.pool_registrations()), (2, 2));
    unused_for_8_days(&repo);
    w.forget_stamps();
    w.fw(&second, &["add", "../second-b", "-b", "b"])
        .assert_ok();
    // Files and registrations, as any spare is discarded; the rest of the
    // repository's directory of the cache stays.
    wait_until("the unused repository's spares", || {
        w.spares().is_empty() && w.pool_registrations() == 0
    });
    assert!(repo.join("pool/fill.lock").is_file());
    assert!(!repo.join("pool/fill.log").exists());
    assert!(repo.join(".main").is_file());
    let list = w.git(&main, &["worktree", "list", "--porcelain"]);
    assert_eq!(list.matches("worktree ").count(), 1, "{list}");
}

#[test]
fn a_fill_is_not_turned_away_by_the_sweeps_of_other_commands() {
    let w = World::new();
    let main = w.main();
    w.pool_size(2);
    // Worktrees whose removal makes a sweep of this repository's pool
    // each, with a leftover in it to look at.
    let wts: Vec<PathBuf> = (0..6).map(|i| w.base.join(format!("plain{i}"))).collect();
    for (i, wt) in wts.iter().enumerate() {
        let name = format!("plain{i}");
        w.git(
            &main,
            &["worktree", "add", "-q", "-b", &name, wt.to_str().unwrap()],
        );
    }
    w.fw(&main, &["pool", "fill"]).assert_ok();
    w.fw(&main, &["pool", "clear"]).assert_ok();
    let pool = w.pool_dir();
    fs::create_dir_all(pool.join(".new-wt-1700000000-2000000000-0/sub")).unwrap();
    let mut c = Command::new(env!("CARGO_BIN_EXE_fast-worktree"));
    w.env(&mut c);
    let fill = c
        .args(["pool", "fill"])
        .current_dir(&main)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    for wt in &wts {
        w.forget_stamps();
        w.fw(&main, &["remove", wt.to_str().unwrap()]).assert_ok();
        let status = w.fw(&main, &["pool", "status"]);
        assert!(!status.out().contains("misses 1"), "{}", status.out());
    }
    let out = fill.wait_with_output().unwrap();
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(!text.contains("another fill is running"), "{text}");
    assert!(text.contains("fill  done: 2 of 2 ready"), "{text}");
    assert_eq!(w.spares().len(), 2);
}

#[test]
fn the_ref_a_removal_keeps_survives_the_sweeps_and_says_when_it_goes() {
    let w = World::new();
    let main = w.main();
    // Uncommitted changes on the worktree's own branch (which the removal
    // deletes: the ref it makes is then on the default branch's commit),
    // and a commit on no branch.
    let own = w.hook_worktree("own");
    fs::write(own.join("notes.txt"), "wip\n").unwrap();
    let det = w.hook_worktree("det");
    w.git(&det, &["checkout", "-q", "--detach"]);
    w.commit(&det, &[("lonely.txt", "x")], "lonely");
    let mut kept = Vec::new();
    for wt in [&own, &det] {
        let sha = w.git(wt, &["rev-parse", "HEAD"]).trim().to_string();
        // The removal's own sweep is due.
        w.forget_stamps();
        let r = w.hook_remove(wt);
        r.assert_ok();
        let name = kept_ref(&r.err());
        assert_eq!(
            w.git(&main, &["rev-parse", &name]).trim(),
            sha,
            "{}",
            r.err()
        );
        // The line that says the ref was made says the day it goes.
        let err = r.err();
        let at = "is deleted by itself on ";
        let i = err.find(at).unwrap_or_else(|| panic!("no date in:\n{err}"));
        let day = &err[i + at.len()..][..10];
        assert!(
            day.len() == 10 && day.as_bytes()[4] == b'-' && day.as_bytes()[7] == b'-',
            "{}",
            r.err()
        );
        assert!(r.err().contains("30 days from now"), "{}", r.err());
        kept.push((name, sha));
    }
    // Every later command sweeps; the refs stay.
    for i in 0..3 {
        w.forget_stamps();
        let name = format!("later{i}");
        w.fw(&main, &["add", &format!("../{name}"), "-b", &name])
            .assert_ok();
    }
    for (name, sha) in &kept {
        assert_eq!(w.git(&main, &["rev-parse", name]).trim(), *sha);
    }
}

/// What `add` has to say while it waits for another one that fills the
/// same cache entry.
#[cfg(target_os = "macos")]
const WAITING_FOR_FILL: &str = "waiting for another add filling ";

/// A world whose cache has the entry of `app` (made by an `add` whose
/// worktree is removed again, so that nothing is left to clone from), and
/// the file a run filling that entry holds the lock on. The entry's
/// project directory is moved to `stash`, where a test puts it back to
/// stand for the run that made it.
#[cfg(target_os = "macos")]
struct FillWorld {
    w: World,
    lock_file: PathBuf,
    project: PathBuf,
    stash: PathBuf,
}

#[cfg(target_os = "macos")]
fn fill_world() -> FillWorld {
    let w = World::new();
    let main = w.main();
    w.fw(&main, &["add", "../wt1", "-b", "f1"]).assert_ok();
    w.fw(&main, &["remove", "../wt1"]).assert_ok();
    let repo = fs::read_dir(&w.cache)
        .unwrap()
        .flatten()
        .find(|e| e.file_name() != "trash" && e.path().is_dir())
        .unwrap()
        .path();
    let key = w.entries_in(&w.cache, "app")[0]
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let project = repo.join("app");
    let stash = w.base.join("stash-app");
    fs::rename(&project, &stash).unwrap();
    FillWorld {
        lock_file: repo.join(format!("fill-app-{key}.lock")),
        project,
        stash,
        w,
    }
}

#[cfg(target_os = "macos")]
fn spawn_add(w: &World, name: &str, extra: &[(&str, &str)]) -> std::process::Child {
    let mut c = Command::new(env!("CARGO_BIN_EXE_fast-worktree"));
    w.env(&mut c);
    for (k, v) in extra {
        c.env(k, v);
    }
    c.args(["add", &format!("../{name}"), "-b", name])
        .current_dir(w.main())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap()
}

/// Block until the child has printed `needle` on stderr.
#[cfg(target_os = "macos")]
#[track_caller]
fn read_until(child: &mut std::process::Child, needle: &str) {
    use std::io::BufRead;
    let mut lines = std::io::BufReader::new(child.stderr.as_mut().unwrap()).lines();
    loop {
        match lines.next() {
            Some(Ok(l)) if l.contains(needle) => return,
            Some(Ok(_)) => {}
            _ => panic!("the child ended without printing {needle:?}"),
        }
    }
}

#[cfg(target_os = "macos")]
fn fill_locks_in(repo: &Path) -> Vec<String> {
    fs::read_dir(repo)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("fill-"))
        .collect()
}

#[cfg(target_os = "macos")]
#[test]
fn an_add_waiting_for_a_fill_clones_the_entry_it_made() {
    let f = fill_world();
    let ci_before = f.w.count("ci ");
    let held = hold_lock(&f.lock_file);
    let mut child = spawn_add(&f.w, "wt2", &[]);
    read_until(&mut child, WAITING_FOR_FILL);
    // The run that held it made the entry.
    fs::rename(&f.stash, &f.project).unwrap();
    drop(held);
    let r = Run(child.wait_with_output().unwrap());
    r.assert_ok();
    assert!(r.out().contains("clone  app from "), "{}", r.out());
    assert_eq!(f.w.count("ci "), ci_before, "{}", f.w.npm_log());
    assert_eq!(
        fill_locks_in(f.lock_file.parent().unwrap()),
        Vec::<String>::new()
    );
}

#[cfg(target_os = "macos")]
#[test]
fn adds_that_find_no_entry_after_the_wait_install_at_once() {
    let f = fill_world();
    let held = hold_lock(&f.lock_file);
    let rdv = f.w.base.join("rdv");
    let together = [
        ("FAKE_NPM_RDV", rdv.to_str().unwrap()),
        ("FAKE_NPM_TOGETHER", "2"),
    ];
    let mut a = spawn_add(&f.w, "wt2", &together);
    let mut b = spawn_add(&f.w, "wt3", &together);
    read_until(&mut a, WAITING_FOR_FILL);
    read_until(&mut b, WAITING_FOR_FILL);
    // The run that held it made nothing (it failed, or the store refused
    // the entry): both go on to `npm ci`, and not one after the other,
    // which the fake npm fails when its `ci` does not start together with
    // the other's.
    drop(held);
    for child in [a, b] {
        let r = Run(child.wait_with_output().unwrap());
        r.assert_ok();
        assert!(r.out().contains("npm ci app ("), "{}", r.out());
    }
    assert_eq!(
        fill_locks_in(f.lock_file.parent().unwrap()),
        Vec::<String>::new()
    );
}

#[cfg(target_os = "macos")]
#[test]
fn the_fill_is_let_go_before_the_project_s_own_commands_run() {
    let w = World::new();
    let main = w.main();
    w.with_config(
        r#"[[clone]]
preset = "npm"
dir = "app"
after = ['ls "$FAST_WORKTREE_CACHE"/*/fill-app-*.lock >/dev/null 2>&1 && echo "after held" >> "$HOOK_LOG" || echo "after free" >> "$HOOK_LOG"']
"#,
    );
    // `npm ci`, then (from the entry it saved, in a worktree that is
    // not there any more) nothing to wait for.
    w.fw(&main, &["add", "../wt1", "-b", "f1"]).assert_ok();
    let log = w.hook_log();
    assert!(log.contains("after free"), "{log}");
    assert!(!log.contains("after held"), "{log}");
}

#[cfg(target_os = "macos")]
#[test]
fn a_failed_clone_of_the_entry_is_not_tried_again_under_the_fill() {
    let w = World::new();
    let main = w.main();
    // `npm ci` leaves `.cache/tool`, which a clone of the entry does not
    // have: the clone fails its verify, the install does not.
    w.with_config("[[clone]]\npreset = \"npm\"\ndir = \"app\"\nverify = \"test -f .cache/tool\"\n");
    w.fw(&main, &["add", "../wt1", "-b", "f1"]).assert_ok();
    w.fw(&main, &["remove", "../wt1"]).assert_ok();
    let ci_before = w.count("ci ");
    let r = w.fw(&main, &["add", "../wt2", "-b", "f2"]);
    r.assert_ok();
    assert!(r.out().contains("npm ci app ("), "{}", r.out());
    assert_eq!(
        r.out()
            .matches("app: verify failed after the clone")
            .count(),
        1,
        "{}",
        r.all()
    );
    assert!(w.count("ci ") > ci_before);
}
