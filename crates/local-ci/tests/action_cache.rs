//! `actions/cache` end to end: a small workflow runs more than once and what a
//! job saved comes back in the next, under the rules of GitHub's action.

#![allow(clippy::disallowed_methods)] // the tests build their own commands

mod common;
use local_ci::exec::{JobResult, Outcome};
use local_ci::{ExecContext, Quiet, RunOptions, Target};
use std::path::{Path, PathBuf};
use std::process::Command;

fn git(dir: &Path, args: &[&str]) {
    let ok = Command::new("git")
        .args([
            "-c",
            "user.email=t@example.com",
            "-c",
            "user.name=t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap()
        .status
        .success();
    assert!(ok, "git {args:?}");
}

struct Lab {
    tmp: common::Tmp,
    repo: PathBuf,
    log: PathBuf,
}

/// The job: the cache step `c` (restore, and save at the end), then a step
/// that writes what `c` said to `$FX_LOG` and what was in the cached directory
/// to `$FX_LOG.data`, and leaves a directory to be saved.
const CACHE_JOB: &str = r#"name: ci
on: pull_request
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - id: c
        uses: actions/cache@v4
        with:
          path: |
            .cache/tool
            !.cache/tool/skip
          key: tool-${{ hashFiles('lock.txt') }}
          restore-keys: |
            tool-
      - run: |
          echo "${{ steps.c.outputs.cache-hit }}|${{ steps.c.outputs.cache-matched-key }}|${{ steps.c.outputs.cache-primary-key }}" > "$FX_LOG"
          cat .cache/tool/data > "$FX_LOG.data" 2>/dev/null || echo none > "$FX_LOG.data"
          mkdir -p .cache/tool
          echo "built-$(cat lock.txt)" > .cache/tool/data
"#;

fn lab_with(workflow: &str) -> Lab {
    let tmp = common::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join(".github/workflows")).unwrap();
    std::fs::write(repo.join(".github/workflows/ci.yml"), workflow).unwrap();
    std::fs::write(repo.join("lock.txt"), "lock-1\n").unwrap();
    std::fs::write(repo.join("a.txt"), "a\n").unwrap();
    git(
        repo.parent().unwrap(),
        &["init", "-q", "-b", "main", "repo"],
    );
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "base"]);
    git(&repo, &["checkout", "-qb", "feature"]);
    std::fs::write(repo.join("a.txt"), "b\n").unwrap();
    git(&repo, &["commit", "-qam", "change"]);
    let log = tmp.path().join("fx.log");
    Lab { tmp, repo, log }
}

impl Lab {
    fn ctx(&self) -> ExecContext {
        let mut env: std::collections::BTreeMap<String, String> = ["PATH"]
            .into_iter()
            .filter_map(|k| Some((k.to_string(), std::env::var(k).ok()?)))
            .collect();
        env.insert(
            "HOME".into(),
            self.tmp.path().join("home").display().to_string(),
        );
        env.insert("FX_LOG".into(), self.log.display().to_string());
        ExecContext::new(env)
    }

    fn commit(&self, path: &str, content: &str) {
        std::fs::write(self.repo.join(path), content).unwrap();
        git(&self.repo, &["add", path]);
        git(&self.repo, &["commit", "-qm", path]);
    }

    /// One run of the workflow with `cache` as the cache directory.
    fn run(&self, cache: &Path) -> JobResult {
        let _ = std::fs::remove_file(&self.log);
        let _ = std::fs::remove_file(self.log.with_extension("log.data"));
        let rep = local_ci::run(
            &self.ctx(),
            RunOptions {
                all_os_legs: false,
                target: Target {
                    base: Some("main".into()),
                    sha: "HEAD".into(),
                    all: false,
                    include_disabled: true,
                    workflows_dirs: vec![],
                    workflows: vec![],
                    jobs: vec![],
                    dir: self.repo.clone(),
                },
                parallel: Some(1),
                no_traffic_controller: true,
                no_portool: true,
                containers: 1,
                keep: false,
                job_timeout: 5.0,
                // the result of the last run must not stand in for this one
                no_cache: true,
                no_build_cache: false,
                cache_dir: cache.to_path_buf(),
                source: None,
            },
            &mut Quiet,
        )
        .unwrap();
        let jobs: Vec<_> = rep.result.units.into_iter().flat_map(|u| u.jobs).collect();
        assert_eq!(jobs.len(), 1);
        jobs.into_iter().next().unwrap()
    }

    fn passed(&self, cache: &Path) -> JobResult {
        let j = self.run(cache);
        assert!(matches!(j.outcome, Outcome::Pass), "{j:?}");
        j
    }

    /// `cache-hit`, `cache-matched-key` and `cache-primary-key` the step said.
    fn said(&self) -> Vec<String> {
        std::fs::read_to_string(&self.log)
            .unwrap()
            .trim()
            .split('|')
            .map(String::from)
            .collect()
    }

    /// What the cached directory held when the job started.
    fn found(&self) -> String {
        std::fs::read_to_string(self.log.with_extension("log.data"))
            .unwrap()
            .trim()
            .to_string()
    }
}

fn notes(j: &JobResult) -> String {
    j.steps
        .iter()
        .filter_map(|s| s.note.clone())
        .collect::<Vec<_>>()
        .join("\n")
}

fn entries(cache: &Path) -> usize {
    local_ci::build_cache::entries(&cache.join("actions")).len()
}

/// The `hashFiles` of a file as the shell computes it: the SHA-256 of the
/// SHA-256 of the file, as bytes.
fn shell_hash(file: &Path) -> String {
    let out = Command::new("sh")
        .arg("-c")
        .arg("shasum -a 256 \"$1\" | cut -d' ' -f1 | xxd -r -p | shasum -a 256 | cut -d' ' -f1")
        .arg("sh")
        .arg(file)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

#[test]
fn the_second_run_gets_back_what_the_first_one_saved() {
    let lab = lab_with(CACHE_JOB);
    let cache = lab.tmp.path().join("cache");
    let key = format!("tool-{}", shell_hash(&lab.repo.join("lock.txt")));

    let first = lab.passed(&cache);
    assert_eq!(lab.said(), ["false", "", key.as_str()]);
    assert_eq!(lab.found(), "none");
    assert!(notes(&first).contains("cache: saved"), "{}", notes(&first));
    assert_eq!(entries(&cache), 1);

    let second = lab.passed(&cache);
    // an exact hit: `cache-hit` is true, the entry is not saved again
    assert_eq!(lab.said(), ["true", key.as_str(), key.as_str()]);
    assert_eq!(lab.found(), "built-lock-1");
    assert!(notes(&second).contains("restored"), "{}", notes(&second));
    assert!(!notes(&second).contains("saved"), "{}", notes(&second));
    assert_eq!(entries(&cache), 1);
}

#[test]
fn a_changed_lock_file_misses_and_restores_the_newest_restore_key() {
    let lab = lab_with(CACHE_JOB);
    let cache = lab.tmp.path().join("cache");
    let old = format!("tool-{}", shell_hash(&lab.repo.join("lock.txt")));
    lab.passed(&cache);

    lab.commit("lock.txt", "lock-2\n");
    let new = format!("tool-{}", shell_hash(&lab.repo.join("lock.txt")));
    assert_ne!(old, new, "hashFiles must follow the file");
    let j = lab.passed(&cache);
    // not an exact match, but the old entry is restored
    assert_eq!(lab.said(), ["false", old.as_str(), new.as_str()]);
    assert_eq!(lab.found(), "built-lock-1");
    // and the new key is saved: both are there now
    assert!(notes(&j).contains("cache: saved"), "{}", notes(&j));
    assert_eq!(entries(&cache), 2);

    // the next run is an exact hit on the new key, with what the last one left
    lab.passed(&cache);
    assert_eq!(lab.said(), ["true", new.as_str(), new.as_str()]);
    assert_eq!(lab.found(), "built-lock-2");
    assert_eq!(entries(&cache), 2);
}

#[test]
fn a_failed_job_saves_nothing() {
    let failing = CACHE_JOB.to_string() + "      - run: exit 1\n";
    let lab = lab_with(&failing);
    let cache = lab.tmp.path().join("cache");
    let j = lab.run(&cache);
    assert!(matches!(j.outcome, Outcome::Fail), "{j:?}");
    assert_eq!(entries(&cache), 0);
}

#[test]
fn another_repository_does_not_get_the_cache() {
    let a = lab_with(CACHE_JOB);
    let b = lab_with(CACHE_JOB);
    let cache = a.tmp.path().join("cache");
    a.passed(&cache);
    assert_eq!(entries(&cache), 1);
    b.passed(&cache);
    // b found nothing, though the key (the same lock file) and the paths are the same
    assert_eq!(b.said()[0], "false");
    assert_eq!(b.said()[1], "");
    assert_eq!(b.found(), "none");
    assert_eq!(entries(&cache), 2);
}

#[test]
fn fail_on_cache_miss_fails_the_job_on_a_miss_and_not_on_a_hit() {
    let wf = CACHE_JOB.replace(
        "          restore-keys: |\n            tool-\n",
        "          fail-on-cache-miss: true\n",
    );
    let lab = lab_with(&wf);
    let cache = lab.tmp.path().join("cache");
    let j = lab.run(&cache);
    assert!(
        matches!(j.outcome, Outcome::Error(_) | Outcome::Fail),
        "{j:?}"
    );
    assert_eq!(entries(&cache), 0);
    // the same key saved by a job without it is a hit
    let lab2 = lab_with(&CACHE_JOB.replace("          restore-keys: |\n            tool-\n", ""));
    lab2.passed(&cache);
    assert_eq!(entries(&cache), 1);
}

#[test]
fn restore_and_save_are_separate_steps() {
    let wf = r#"name: ci
on: pull_request
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - id: r
        uses: actions/cache/restore@v4
        with:
          path: .cache/tool
          key: split-1
      - run: |
          echo "${{ steps.r.outputs.cache-hit }}" > "$FX_LOG"
          cat .cache/tool/data > "$FX_LOG.data" 2>/dev/null || echo none > "$FX_LOG.data"
          mkdir -p .cache/tool && echo made > .cache/tool/data
      - uses: actions/cache/save@v4
        with:
          path: .cache/tool
          key: split-1
"#;
    let lab = lab_with(wf);
    let cache = lab.tmp.path().join("cache");
    let j = lab.passed(&cache);
    assert_eq!(lab.said(), ["false"]);
    assert!(
        notes(&j).contains("cache: saved `split-1`"),
        "{}",
        notes(&j)
    );
    assert_eq!(entries(&cache), 1);
    // the second one restores, and the save finds the entry there
    let j = lab.passed(&cache);
    assert_eq!(lab.said(), ["true"]);
    assert_eq!(lab.found(), "made");
    assert!(notes(&j).contains("already has an entry"), "{}", notes(&j));
    assert_eq!(entries(&cache), 1);
}

#[test]
fn a_path_outside_the_workspace_and_home_is_not_saved() {
    let wf = CACHE_JOB.replace("            .cache/tool\n", "            /usr/lib\n");
    let lab = lab_with(&wf);
    let cache = lab.tmp.path().join("cache");
    let j = lab.passed(&cache);
    assert!(notes(&j).contains("outside the workspace"), "{}", notes(&j));
    assert_eq!(entries(&cache), 0);
}
