//! GitHub Actions features end to end: a small repository with a workflow is
//! run with `local_ci::run`, and what the steps did is read back from the
//! result and from the files they wrote.

#![allow(clippy::disallowed_methods)] // the tests build their own commands

mod common;
use local_ci::exec::{JobResult, Outcome};
use local_ci::{ExecContext, Quiet, RunOptions, Target};
use std::os::unix::fs::PermissionsExt;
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

pub struct Lab {
    pub tmp: common::Tmp,
    pub repo: PathBuf,
    /// Where the steps write what they saw (`$FX`).
    pub out: PathBuf,
    /// Put first on the `PATH` of the steps (fake tools).
    pub bin: PathBuf,
}

/// A repository whose workflow `ci.yml` is `workflow`, with `files` beside it.
pub fn lab(workflow: &str, files: &[(&str, &str)]) -> Lab {
    let tmp = common::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join(".github/workflows")).unwrap();
    std::fs::write(repo.join(".github/workflows/ci.yml"), workflow).unwrap();
    std::fs::write(repo.join("a.txt"), "a\n").unwrap();
    for (path, text) in files {
        let p = repo.join(path);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, text).unwrap();
    }
    git(tmp.path(), &["init", "-q", "-b", "main", "repo"]);
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "base"]);
    git(&repo, &["checkout", "-qb", "feature"]);
    std::fs::write(repo.join("a.txt"), "b\n").unwrap();
    git(&repo, &["commit", "-qam", "change"]);
    let out = tmp.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let bin = tmp.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    Lab {
        tmp,
        repo,
        out,
        bin,
    }
}

impl Lab {
    /// A fake `name` on the steps' `PATH` that prints `output` and exits 0.
    pub fn tool(&self, name: &str, output: &str) {
        let p = self.bin.join(name);
        std::fs::write(&p, format!("#!/bin/sh\necho '{output}'\n")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    pub fn ctx(&self) -> ExecContext {
        let path = format!(
            "{}:{}",
            self.bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let mut env = std::collections::BTreeMap::new();
        env.insert("PATH".to_string(), path);
        env.insert(
            "HOME".into(),
            self.tmp.path().join("home").display().to_string(),
        );
        env.insert("FX".into(), self.out.display().to_string());
        ExecContext::new(env)
    }

    pub fn options(&self) -> RunOptions {
        RunOptions {
            all_os_legs: false,
            target: Target {
                base: Some("main".into()),
                sha: "HEAD".into(),
                all: true,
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
            no_cache: true,
            no_build_cache: true,
            cache_dir: self.tmp.path().join("cache"),
            source: None,
        }
    }

    pub fn run_with(&self, opts: RunOptions) -> Vec<JobResult> {
        let rep = local_ci::run(&self.ctx(), opts, &mut Quiet).unwrap();
        rep.result.units.into_iter().flat_map(|u| u.jobs).collect()
    }

    pub fn run(&self) -> Vec<JobResult> {
        self.run_with(self.options())
    }

    pub fn said(&self, name: &str) -> String {
        std::fs::read_to_string(self.out.join(name))
            .unwrap_or_else(|e| panic!("{name}: {e}"))
            .trim()
            .to_string()
    }
}

pub fn job<'a>(jobs: &'a [JobResult], id: &str) -> &'a JobResult {
    jobs.iter()
        .find(|j| j.job == id)
        .unwrap_or_else(|| panic!("no job {id} in {jobs:#?}"))
}

pub fn passed<'a>(jobs: &'a [JobResult], id: &str) -> &'a JobResult {
    let j = job(jobs, id);
    assert!(matches!(j.outcome, Outcome::Pass), "{j:#?}");
    j
}

fn note(j: &JobResult, step: usize) -> String {
    j.steps[step].note.clone().unwrap_or_default()
}

fn sha256_hex(bytes: &[u8]) -> Vec<u8> {
    use sha2::Digest;
    sha2::Sha256::digest(bytes).to_vec()
}

#[test]
fn hash_files_in_if_env_run_and_outputs() {
    let wf = r#"on: push
jobs:
  h:
    runs-on: ubuntu-latest
    outputs:
      lock: ${{ hashFiles('lock.txt') }}
    env:
      JOB_HASH: ${{ hashFiles('lock.txt') }}
    steps:
      - if: hashFiles('lock.txt') != ''
        env:
          STEP_HASH: ${{ hashFiles('**/lock.txt') }}
        run: |
          echo "${{ hashFiles('lock.txt') }}" > "$FX/run"
          echo "$STEP_HASH" > "$FX/env"
          echo "$JOB_HASH" > "$FX/job"
      - if: hashFiles('none/**') != ''
        run: echo no > "$FX/never"
      - run: echo "[${{ hashFiles('../outside', '/etc/passwd') }}]" > "$FX/outside"
"#;
    let lab = lab(wf, &[("lock.txt", "lock-1\n")]);
    let jobs = lab.run();
    let j = passed(&jobs, "h");
    let mut outer = Vec::new();
    outer.extend(sha256_hex(b"lock-1\n"));
    let want: String = sha256_hex(&outer)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(lab.said("run"), want);
    assert_eq!(lab.said("env"), want);
    assert_eq!(lab.said("job"), want);
    assert_eq!(lab.said("outside"), "[]");
    assert!(!lab.out.join("never").exists());
    assert!(matches!(&j.steps[1].outcome, Outcome::Skip(r) if r == "if: false"));
}

#[test]
fn workflow_commands_become_notes_and_masks() {
    let wf = r#"on: push
jobs:
  c:
    runs-on: ubuntu-latest
    outputs:
      leak: ${{ steps.one.outputs.v }}
      fine: ${{ steps.one.outputs.w }}
    steps:
      - id: one
        run: |
          echo "::add-mask::sup3rsecret"
          echo "value sup3rsecret"
          echo "::error file=src/a.rs,line=3::broke at sup3rsecret"
          echo "::warning::careful"
          echo "::group::Build"
          echo "::endgroup::"
          echo "::stop-commands::pause1"
          echo "::error::not an annotation"
          echo "::pause1::"
          echo "v=sup3rsecret" >> "$GITHUB_OUTPUT"
          echo "w=plain" >> "$GITHUB_OUTPUT"
      - run: echo "later sup3rsecret"
"#;
    let lab = lab(wf, &[]);
    let jobs = lab.run();
    let j = passed(&jobs, "c");
    let n = note(j, 0);
    assert!(
        n.starts_with("1 error, 1 warning: error src/a.rs:3: broke at ***; warning careful"),
        "{n}"
    );
    let log = std::fs::read_to_string(j.steps[0].log.as_ref().unwrap()).unwrap();
    assert!(!log.contains("sup3rsecret"), "{log}");
    assert!(log.contains("::add-mask::***"), "{log}");
    assert!(log.contains("value ***"), "{log}");
    let later = std::fs::read_to_string(j.steps[1].log.as_ref().unwrap()).unwrap();
    assert_eq!(later.trim(), "later ***");
    // a job output holding a masked value is not passed on
    assert!(
        note(j, 1).contains("job output leak holds the GitHub token or a masked value"),
        "{}",
        note(j, 1)
    );
}

#[test]
fn the_step_summary_is_kept_beside_the_log() {
    let wf = r##"on: push
jobs:
  s:
    runs-on: ubuntu-latest
    steps:
      - run: |
          echo "::add-mask::hidden-value"
          echo "# Results" >> "$GITHUB_STEP_SUMMARY"
          echo "all good hidden-value" >> "$GITHUB_STEP_SUMMARY"
      - run: head -c 1100000 /dev/zero | tr '\0' 'x' >> "$GITHUB_STEP_SUMMARY"
      - run: echo nothing
"##;
    let lab = lab(wf, &[]);
    let jobs = lab.run();
    let j = passed(&jobs, "s");
    let log = j.steps[0].log.clone().unwrap();
    let summary = log.with_extension("summary.md");
    assert_eq!(
        std::fs::read_to_string(&summary).unwrap(),
        "# Results\nall good ***\n"
    );
    assert_eq!(
        note(j, 0),
        format!(
            "step summary {}",
            summary.file_name().unwrap().to_string_lossy()
        )
    );
    let big = j.steps[1].log.clone().unwrap().with_extension("summary.md");
    assert_eq!(std::fs::metadata(&big).unwrap().len(), 1024 * 1024);
    assert!(note(j, 1).ends_with("(cut at 1 MiB)"), "{}", note(j, 1));
    assert_eq!(j.steps[2].note, None);
}

#[test]
fn setup_actions_check_the_tools_they_set_up() {
    let wf = r#"on: push
jobs:
  t:
    runs-on: ubuntu-latest
    steps:
      - uses: pnpm/action-setup@v4
      - uses: oven-sh/setup-bun@v2
        with:
          bun-version: 1.1.4
      - uses: astral-sh/setup-uv@v5
        with:
          version: 0.4.0
      - uses: jdx/mise-action@v2
"#;
    let lab = lab(
        wf,
        &[(
            "package.json",
            r#"{"packageManager":"pnpm@9.1.0+sha512.x"}"#,
        )],
    );
    lab.tool("pnpm", "9.1.0");
    lab.tool("bun", "1.1.4");
    lab.tool("uv", "uv 0.5.1 (abc 2024-11-01)");
    lab.tool("mise", "2024.12.1 macos-arm64");
    let jobs = lab.run();
    let j = passed(&jobs, "t");
    assert_eq!(note(j, 0), "9.1.0");
    assert_eq!(note(j, 1), "1.1.4");
    assert_eq!(note(j, 2), "wants 0.4.0, have uv 0.5.1 (abc 2024-11-01)");
    assert_eq!(note(j, 3), "2024.12.1 macos-arm64");
    assert!(j.steps.iter().all(|s| matches!(s.outcome, Outcome::Pass)));
}

#[test]
fn a_setup_action_without_its_tool_or_with_run_install_fails() {
    let wf = r#"on: push
jobs:
  t:
    runs-on: ubuntu-latest
    steps:
      - uses: pnpm/action-setup@v4
        with:
          run_install: true
  u:
    runs-on: ubuntu-latest
    steps:
      - uses: oven-sh/setup-bun@v2
"#;
    let lab = lab(wf, &[]);
    // a PATH with only the fake tools and the basics: no bun
    let jobs = lab.run();
    let t = job(&jobs, "t");
    assert!(
        matches!(&t.steps[0].outcome, Outcome::Error(e) if e.contains("run_install")),
        "{t:#?}"
    );
    let u = job(&jobs, "u");
    if Command::new("bun").arg("--version").output().is_err() {
        assert!(
            matches!(&u.steps[0].outcome, Outcome::Error(e) if e == "`bun` not found"),
            "{u:#?}"
        );
    }
}

#[test]
fn checkout_path_links_the_workspace_and_rejects_leaving_it() {
    let wf = r#"on: push
jobs:
  p:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          path: sub/dir
      - working-directory: sub/dir
        run: cat a.txt > "$FX/seen"
      - uses: actions/checkout@v4
        with:
          repository: someone/other
          path: other
  bad:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          path: ../escape
  sub:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          submodules: recursive
"#;
    let lab = lab(
        wf,
        &[(
            ".gitmodules",
            "[submodule \"v\"]\n\tpath = vendor/v\n\turl = x\n",
        )],
    );
    let jobs = lab.run();
    let p = passed(&jobs, "p");
    assert_eq!(lab.said("seen"), "b");
    assert_eq!(note(p, 0), "checkout: sub/dir is the workspace");
    assert!(
        matches!(&p.steps[2].outcome, Outcome::Skip(r) if r == "checkout of another repository (someone/other)"),
        "{p:#?}"
    );
    let bad = job(&jobs, "bad");
    assert!(
        matches!(&bad.steps[0].outcome, Outcome::Error(e) if e.contains("not inside the workspace")),
        "{bad:#?}"
    );
    let sub = job(&jobs, "sub");
    assert!(
        matches!(&sub.steps[0].outcome, Outcome::Error(e) if e.contains("submodule vendor/v")),
        "{sub:#?}"
    );
}

const GREET: &str = r#"name: greet
inputs:
  who:
    default: world
outputs:
  said:
    value: ${{ steps.say.outputs.text }}
runs:
  using: composite
  steps:
    - id: say
      shell: bash
      run: |
        echo "text=hi ${{ inputs.who }}" >> "$GITHUB_OUTPUT"
        echo "$GREETING ${{ inputs.who }}" > "$FX/greet-${{ inputs.who }}"
        test -f "$GITHUB_ACTION_PATH/action.yml" && echo yes > "$FX/action-path"
    - id: nested
      uses: ./.github/actions/inner
      with:
        n: ${{ inputs.who }}
    - shell: bash
      run: echo "${{ steps.nested.outputs.got }}" > "$FX/nested-${{ inputs.who }}"
"#;

const INNER: &str = r#"inputs:
  n: {}
outputs:
  got:
    value: inner-${{ inputs.n }}
runs:
  using: composite
  steps:
    - shell: sh
      run: echo inner
"#;

const FAILING: &str = r#"runs:
  using: composite
  steps:
    - shell: bash
      run: exit 3
    - shell: bash
      run: echo after > "$FX/after-failure"
"#;

#[test]
fn local_composite_actions_run_in_their_own_scope() {
    let wf = r#"on: push
jobs:
  a:
    runs-on: ubuntu-latest
    steps:
      - id: g
        uses: ./.github/actions/greet
        env:
          GREETING: hello
        with:
          who: you
      - uses: ./.github/actions/greet
        env:
          GREETING: hey
      - run: echo "${{ steps.g.outputs.said }}|${{ steps.g.outcome }}|${{ steps.say.outcome }}" > "$FX/outer"
      - if: false
        uses: ./.github/actions/greet
        with:
          who: never
"#;
    let lab = lab(
        wf,
        &[
            (".github/actions/greet/action.yml", GREET),
            (".github/actions/inner/action.yaml", INNER),
        ],
    );
    let jobs = lab.run();
    let j = passed(&jobs, "a");
    assert_eq!(lab.said("greet-you"), "hello you");
    assert_eq!(lab.said("greet-world"), "hey world");
    assert_eq!(lab.said("nested-you"), "inner-you");
    assert_eq!(lab.said("action-path"), "yes");
    // the action's own step ids stay in its scope
    assert_eq!(lab.said("outer"), "hi you|success|");
    assert!(!lab.out.join("greet-never").exists());
    // 3 steps of each action, the outer step, and the skipped action's steps
    assert_eq!(j.steps.len(), 3 + 3 + 1 + 3);
    assert!(j.steps[7..]
        .iter()
        .all(|s| matches!(&s.outcome, Outcome::Skip(r) if r == "if: false")));
}

#[test]
fn a_failing_composite_step_fails_the_job_unless_its_step_continues() {
    let wf = r#"on: push
jobs:
  fails:
    runs-on: ubuntu-latest
    steps:
      - uses: ./.github/actions/failing
      - run: echo next > "$FX/next"
  continues:
    runs-on: ubuntu-latest
    steps:
      - id: f
        continue-on-error: true
        uses: ./.github/actions/failing
      - run: echo "${{ steps.f.outcome }}/${{ steps.f.conclusion }}" > "$FX/continued"
  escapes:
    runs-on: ubuntu-latest
    steps:
      - uses: ./../outside
"#;
    let lab = lab(wf, &[(".github/actions/failing/action.yml", FAILING)]);
    let jobs = lab.run();
    let fails = job(&jobs, "fails");
    assert!(matches!(fails.outcome, Outcome::Fail), "{fails:#?}");
    assert!(!lab.out.join("next").exists());
    assert!(!lab.out.join("after-failure").exists());
    passed(&jobs, "continues");
    assert_eq!(lab.said("continued"), "failure/success");
    let escapes = job(&jobs, "escapes");
    assert!(
        matches!(&escapes.outcome, Outcome::Error(e) if e.contains("the path leaves the repository")),
        "{escapes:#?}"
    );
}

const CALLED: &str = r#"on:
  workflow_call:
    inputs:
      target:
        type: string
        required: true
      flag:
        type: boolean
        default: true
    outputs:
      result:
        value: ${{ jobs.build.outputs.r }}
jobs:
  build:
    runs-on: ubuntu-latest
    outputs:
      r: ${{ steps.s.outputs.r }}
    steps:
      - id: s
        run: |
          echo "r=built-${{ inputs.target }}" >> "$GITHUB_OUTPUT"
          echo "${{ inputs.target }}" > "$FX/called-target"
  check:
    needs: build
    if: inputs.flag
    runs-on: ubuntu-latest
    steps:
      - run: echo "${{ needs.build.outputs.r }}" > "$FX/called-check"
"#;

#[test]
fn a_local_reusable_workflow_runs_its_jobs_and_gives_its_outputs() {
    let wf = r#"on: push
jobs:
  first:
    runs-on: ubuntu-latest
    outputs:
      t: ${{ steps.o.outputs.t }}
    steps:
      - id: o
        run: echo "t=prod" >> "$GITHUB_OUTPUT"
  call:
    needs: first
    uses: ./.github/workflows/called.yml
    with:
      target: ${{ needs.first.outputs.t }}
  quiet:
    uses: ./.github/workflows/called.yml
    with:
      target: q
      flag: false
  after:
    needs: call
    runs-on: ubuntu-latest
    steps:
      - run: echo "${{ needs.call.outputs.result }}|${{ needs.call.result }}" > "$FX/after"
"#;
    let lab = lab(wf, &[(".github/workflows/called.yml", CALLED)]);
    let jobs = lab.run();
    passed(&jobs, "call--build");
    passed(&jobs, "call--check");
    passed(&jobs, "call");
    passed(&jobs, "after");
    assert_eq!(lab.said("after"), "built-prod|success");
    assert_eq!(lab.said("called-check"), "built-prod");
    let skipped = job(&jobs, "quiet--check");
    assert!(matches!(&skipped.outcome, Outcome::Skip(_)), "{skipped:#?}");
}

#[test]
fn a_failing_called_job_fails_the_call() {
    let called = "on: workflow_call\njobs:\n  boom:\n    runs-on: ubuntu-latest\n    steps:\n      - run: exit 1\n";
    let wf = r#"on: push
jobs:
  call:
    uses: ./.github/workflows/boom.yml
  after:
    needs: call
    if: always()
    runs-on: ubuntu-latest
    steps:
      - run: echo "${{ needs.call.result }}" > "$FX/after"
  cycle:
    uses: ./.github/workflows/ci.yml
"#;
    let lab = lab(wf, &[(".github/workflows/boom.yml", called)]);
    let jobs = lab.run();
    let call = job(&jobs, "call");
    assert!(
        matches!(&call.outcome, Outcome::Error(e) if e == "called job boom did not succeed"),
        "{call:#?}"
    );
    assert_eq!(lab.said("after"), "failure");
    let cycle = job(&jobs, "cycle");
    assert!(
        matches!(&cycle.outcome, Outcome::Error(e) if e.contains("calls itself")),
        "{cycle:#?}"
    );
}
