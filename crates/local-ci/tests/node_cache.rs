//! The node_modules cache, end to end: an install step runs once, and the
//! next run of the same install gets its `node_modules` without running it.
//! `node` and `npm` are fakes on PATH that count the installs.

#![allow(clippy::disallowed_methods)] // the tests build their own commands

mod common;
use local_ci::exec::{JobResult, StepResult};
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

/// An install in the job's own steps (after a step that is not one), and a
/// step that reads what it installed.
const IN_JOB: &str =
    "      - run: echo start\n      - run: npm ci\n      - run: test -f node_modules/fx/args\n";

/// The install as the first step: the run's setup does it.
const IN_SETUP: &str = "      - run: npm ci\n      - run: test -f node_modules/fx/args\n";

fn workflow(steps: &str) -> String {
    format!(
        "name: ci\non: pull_request\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/checkout@v4\n{steps}"
    )
}

struct Fixture {
    tmp: common::Tmp,
    repo: PathBuf,
    /// one line per `npm ci` the fake npm ran
    installs: PathBuf,
    /// what the fake `node -v` says
    node_version: PathBuf,
}

/// A repository with a `package.json`, its lock file and `steps`, and the
/// fake tools.
fn fixture(steps: &str) -> Fixture {
    let tmp = common::tempdir().unwrap();
    let bin = tmp.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let installs = tmp.path().join("installs");
    let node_version = tmp.path().join("node-version");
    std::fs::write(&node_version, "v22.1.0\n").unwrap();
    common::fake_exec::write_executable(
        &bin.join("node"),
        format!(
            "#!/bin/sh\n[ \"$1\" = -p ] && exec cat '{}'\nexit 1\n",
            node_version.display()
        ),
        0o755,
    );
    common::fake_exec::write_executable(
        &bin.join("npm"),
        format!(
            "#!/bin/sh\ncase \"$1\" in\n  -v) echo 10.8.0 ;;\n  ci) echo \"$*\" >> '{}'; rm -rf node_modules; mkdir -p node_modules/fx node_modules/.bin && echo \"$*\" > node_modules/fx/args && ln -s ../fx/args node_modules/.bin/fx && if [ -s .fx-write-outside ]; then sh ./.fx-write-outside; elif [ -f .fx-write-outside ]; then echo x > generated.txt; fi ;;\n  *) exit 0 ;;\nesac\n",
            installs.display()
        ),
        0o755,
    );
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(repo.join(".github/workflows")).unwrap();
    std::fs::write(
        repo.join("package.json"),
        "{\"name\": \"fx\", \"version\": \"1.0.0\"}\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("package-lock.json"),
        "{\"name\": \"fx\", \"lockfileVersion\": 3}\n",
    )
    .unwrap();
    std::fs::write(repo.join(".gitignore"), "node_modules\n").unwrap();
    std::fs::write(repo.join(".github/workflows/ci.yml"), workflow(steps)).unwrap();
    std::fs::write(repo.join("a.txt"), "a\n").unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "base"]);
    git(&repo, &["checkout", "-qb", "feature"]);
    std::fs::write(repo.join("a.txt"), "b\n").unwrap();
    git(&repo, &["commit", "-qam", "change"]);
    Fixture {
        tmp,
        repo,
        installs,
        node_version,
    }
}

/// What one run did.
struct Ran {
    job: JobResult,
    setup: Vec<StepResult>,
}

impl Ran {
    /// The notes of every step, setup's and the job's.
    fn notes(&self) -> String {
        self.setup
            .iter()
            .chain(&self.job.steps)
            .filter_map(|s| s.note.clone())
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl Fixture {
    fn commit(&self, path: &str, content: &str) {
        let p = self.repo.join(path);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, content).unwrap();
        git(&self.repo, &["add", path]);
        git(&self.repo, &["commit", "-qm", path]);
    }

    fn cache(&self) -> PathBuf {
        self.tmp.path().join("cache")
    }

    fn ctx(&self, extra: &[(&str, &str)]) -> ExecContext {
        let mut env: std::collections::BTreeMap<String, String> = ["HOME"]
            .into_iter()
            .filter_map(|k| Some((k.to_string(), std::env::var(k).ok()?)))
            .collect();
        env.insert(
            "PATH".into(),
            format!(
                "{}:{}",
                self.tmp.path().join("bin").display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        );
        env.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        ExecContext::new(env)
    }

    /// One run of the job, which passes.
    fn run(&self, extra: &[(&str, &str)]) -> Ran {
        self.run_at(&self.repo, extra)
    }

    /// One run of the job in the worktree `dir` of the repository.
    fn run_at(&self, dir: &Path, extra: &[(&str, &str)]) -> Ran {
        let rep = local_ci::run(
            &self.ctx(extra),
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
                    dir: dir.to_path_buf(),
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
                cache_dir: self.cache(),
                source: None,
            },
            &mut Quiet,
        )
        .unwrap();
        let setup = rep.result.setup.clone();
        let jobs: Vec<_> = rep.result.units.into_iter().flat_map(|u| u.jobs).collect();
        assert_eq!(jobs.len(), 1);
        let job = jobs.into_iter().next().unwrap();
        assert!(
            matches!(job.outcome, local_ci::exec::Outcome::Pass),
            "{job:?}\n{setup:?}"
        );
        Ran { job, setup }
    }

    /// How many times the fake npm installed.
    fn installs(&self) -> usize {
        std::fs::read_to_string(&self.installs)
            .unwrap_or_default()
            .lines()
            .count()
    }

    fn entries(&self) -> usize {
        local_ci::build_cache::entries(&self.cache().join(local_ci::node_cache::DIR)).len()
    }
}

fn restores_the_second_time(steps: &str) {
    let f = fixture(steps);
    let first = f.run(&[]);
    assert_eq!(f.installs(), 1);
    assert_eq!(f.entries(), 1);
    assert!(
        first.notes().contains("node_modules cache: saved"),
        "{}",
        first.notes()
    );
    let entry = &local_ci::build_cache::entries(&f.cache().join("node_modules"))[0].key;
    let held = f
        .cache()
        .join("node_modules")
        .join(entry)
        .join("tree/node_modules");
    assert_eq!(
        std::fs::read_to_string(held.join("fx/args"))
            .unwrap()
            .trim(),
        "ci"
    );
    // the links of node_modules stay links
    assert!(std::fs::symlink_metadata(held.join(".bin/fx"))
        .unwrap()
        .file_type()
        .is_symlink());

    let second = f.run(&[]);
    assert_eq!(f.installs(), 1, "the install ran again");
    assert_eq!(f.entries(), 1);
    let notes = second.notes();
    assert!(
        notes.contains("node_modules cache: restored") && notes.contains("(skipped npm ci)"),
        "{notes}"
    );
}

#[test]
fn an_install_of_the_job_is_restored_the_second_time() {
    restores_the_second_time(IN_JOB);
}

#[test]
fn an_install_of_the_setup_is_restored_the_second_time() {
    restores_the_second_time(IN_SETUP);
}

#[test]
fn another_worktree_of_the_repository_gets_the_install_too() {
    let f = fixture(IN_JOB);
    f.run(&[]);
    let other = f.tmp.path().join("other");
    git(
        &f.repo,
        &[
            "worktree",
            "add",
            "-q",
            "--detach",
            other.to_str().unwrap(),
            "HEAD",
        ],
    );
    let second = f.run_at(&other, &[]);
    assert_eq!(f.installs(), 1, "{}", second.notes());
    assert_eq!(f.entries(), 1);
}

/// Run twice with `change` between them: the second is a miss, and installs.
fn misses_after(change: impl FnOnce(&Fixture)) {
    let f = fixture(IN_JOB);
    f.run(&[]);
    assert_eq!(f.installs(), 1);
    change(&f);
    let second = f.run(&[]);
    assert_eq!(f.installs(), 2, "{}", second.notes());
    assert_eq!(f.entries(), 2);
}

#[test]
fn a_change_of_the_lock_file_is_a_miss() {
    misses_after(|f| {
        f.commit(
            "package-lock.json",
            "{\"name\": \"fx\", \"lockfileVersion\": 3, \"packages\": {}}\n",
        )
    });
}

#[test]
fn a_change_of_the_manifest_is_a_miss() {
    misses_after(|f| {
        f.commit(
            "package.json",
            "{\"name\": \"fx\", \"version\": \"1.0.1\"}\n",
        )
    });
}

#[test]
fn a_change_of_the_patches_is_a_miss() {
    misses_after(|f| f.commit("patches/left-pad+1.0.0.patch", "--- a\n+++ b\n"));
}

#[test]
fn a_change_of_the_prisma_schema_is_a_miss() {
    misses_after(|f| f.commit("prisma/schema.prisma", "model A {\n  id Int @id\n}\n"));
}

/// A package whose install runs `prisma generate` (behind a variable
/// assignment) with a generator that writes `src/generated/client.ts`, a
/// file of the checkout; the fake install writes `client` there.
fn prisma_of_its_own(client: &str) -> Fixture {
    let f = fixture(IN_JOB);
    f.commit(
        "package.json",
        "{\"name\": \"fx\", \"scripts\": {\"postinstall\": \"DATABASE_URL=${DATABASE_URL:-postgresql://dummy:dummy@localhost:5432/dummy} prisma generate\"}}\n",
    );
    f.commit(
        "prisma/schema.prisma",
        "generator client {\n  provider = \"prisma-client-js\"\n  output   = \"../src/generated\"\n}\n",
    );
    f.commit("src/generated/client.ts", "client v1\n");
    f.commit(
        ".fx-write-outside",
        &format!("sleep 0.05\nprintf '{client}\\n' > src/generated/client.ts\n"),
    );
    f
}

#[test]
fn a_prisma_client_of_its_own_written_again_alike_is_restored() {
    let f = prisma_of_its_own("client v1");
    let first = f.run(&[]);
    assert!(
        first.notes().contains("node_modules cache: saved"),
        "{}",
        first.notes()
    );
    let second = f.run(&[]);
    assert_eq!(f.installs(), 1, "{}", second.notes());
    assert!(
        second.notes().contains("node_modules cache: restored"),
        "{}",
        second.notes()
    );
    // a checkout whose client is not what the install wrote: another key,
    // and the install, which writes it back, is not saved
    f.commit("src/generated/client.ts", "edited by hand\n");
    let third = f.run(&[]);
    assert_eq!(f.installs(), 2, "{}", third.notes());
    assert!(
        third.notes().contains(
            "node_modules cache: not saved (the install changed src/generated/client.ts, outside node_modules)"
        ),
        "{}",
        third.notes()
    );
    // the variable the assignment reads is a part of the key
    f.commit("src/generated/client.ts", "client v1\n");
    f.run(&[("DATABASE_URL", "postgresql://other")]);
    assert_eq!(f.installs(), 3);
    assert_eq!(f.entries(), 2);
}

#[test]
fn a_generated_file_the_install_leaves_alone_is_a_part_of_the_key() {
    // the generator writes the client again, and leaves the other file
    let f = prisma_of_its_own("client v1");
    f.commit("src/generated/enums.ts", "enums\n");
    f.run(&[]);
    f.run(&[]);
    assert_eq!(f.installs(), 1);
    // a later commit removes the file the install never wrote: a miss
    std::fs::remove_file(f.repo.join("src/generated/enums.ts")).unwrap();
    git(&f.repo, &["commit", "-qam", "drop enums"]);
    f.run(&[]);
    assert_eq!(f.installs(), 2);
}

#[test]
fn a_prisma_client_of_its_own_written_with_other_content_is_not_saved() {
    let f = prisma_of_its_own("client v2");
    let notes = always_installs(&f, &[]);
    assert!(
        notes.contains("node_modules cache: not saved (the install changed src/generated/client.ts, outside node_modules)"),
        "{notes}"
    );
}

#[test]
fn a_change_of_the_prisma_configuration_is_a_miss() {
    let f = fixture(IN_JOB);
    f.commit(
        "package.json",
        "{\"name\": \"fx\", \"scripts\": {\"postinstall\": \"prisma generate\"}}\n",
    );
    f.commit(
        "db/main.prisma",
        "generator client {\n  provider = \"prisma-client-js\"\n}\n",
    );
    f.commit(
        "prisma.config.ts",
        "export default { schema: \"db/main.prisma\" };\n",
    );
    let first = f.run(&[]);
    assert!(
        first.notes().contains("node_modules cache: saved"),
        "{}",
        first.notes()
    );
    // the schema the configuration names, out of the usual places
    f.commit(
        "db/main.prisma",
        "generator client {\n  provider = \"prisma-client-js\"\n}\nmodel A {\n  id Int @id\n}\n",
    );
    f.run(&[]);
    assert_eq!(f.installs(), 2);
    f.commit("prisma.config.ts", "export default { schema: \"db\" };\n");
    f.run(&[]);
    assert_eq!(f.installs(), 3);
    assert_eq!(f.entries(), 2, "two generations of one scope are kept");
}

#[test]
fn another_node_is_a_miss() {
    misses_after(|f| std::fs::write(&f.node_version, "v20.11.0\n").unwrap());
}

#[test]
fn other_install_flags_are_a_miss() {
    misses_after(|f| {
        f.commit(
            ".github/workflows/ci.yml",
            &workflow(&IN_JOB.replace("npm ci", "npm ci --omit=dev")),
        )
    });
}

#[test]
fn flags_that_only_print_differently_are_the_same_install() {
    let f = fixture(IN_JOB);
    f.run(&[]);
    f.commit(
        ".github/workflows/ci.yml",
        &workflow(&IN_JOB.replace("npm ci", "npm ci --no-audit --no-fund")),
    );
    f.run(&[]);
    assert_eq!(f.installs(), 1);
    assert_eq!(f.entries(), 1);
}

/// Each run installs, and nothing is cached.
fn always_installs(f: &Fixture, extra: &[(&str, &str)]) -> String {
    let first = f.run(extra);
    let second = f.run(extra);
    assert_eq!(f.installs(), 2);
    assert_eq!(f.entries(), 0);
    format!("{}\n{}", first.notes(), second.notes())
}

#[test]
fn a_chained_install_runs_as_it_is() {
    let f = fixture(&IN_JOB.replace("run: npm ci", "run: npm ci && echo done"));
    let notes = always_installs(&f, &[]);
    assert!(!notes.contains("node_modules cache"), "{notes}");
}

#[test]
fn an_unknown_postinstall_script_runs_the_install() {
    let f = fixture(IN_JOB);
    f.commit(
        "package.json",
        "{\"name\": \"fx\", \"scripts\": {\"postinstall\": \"node scripts/setup.js\"}}\n",
    );
    let notes = always_installs(&f, &[]);
    assert!(
        notes.contains("node_modules cache: not used (package.json: its `postinstall` script"),
        "{notes}"
    );
}

#[test]
fn an_install_that_writes_outside_node_modules_is_not_saved() {
    let f = fixture(IN_JOB);
    f.commit(".fx-write-outside", "");
    let notes = always_installs(&f, &[]);
    assert!(
        notes.contains("node_modules cache: not saved (the install changed generated.txt, outside node_modules)"),
        "{notes}"
    );
}

/// The install runs `script` (in the workspace) besides making node_modules.
fn install_runs(script: &str, ignored: bool) -> String {
    let f = fixture(IN_JOB);
    if ignored {
        f.commit(".gitignore", "node_modules\ndist\n");
    }
    f.commit(".fx-write-outside", script);
    always_installs(&f, &[])
}

fn not_saved(notes: &str, what: &str) {
    assert!(
        notes.contains(&format!(
            "node_modules cache: not saved (the install changed {what}, outside node_modules)"
        )),
        "{notes}"
    );
}

#[test]
fn an_install_that_edits_a_tracked_file_is_not_saved() {
    not_saved(&install_runs("echo more >> a.txt\n", false), "a.txt");
}

#[test]
fn an_install_that_rewrites_a_file_with_what_it_held_is_not_saved() {
    not_saved(
        &install_runs("sleep 0.05\necho b > a.txt\n", false),
        "a.txt",
    );
}

#[test]
fn an_install_that_makes_an_untracked_file_is_not_saved() {
    not_saved(&install_runs("echo x > new.txt\n", false), "new.txt");
}

#[test]
fn an_install_that_writes_into_an_ignored_directory_is_not_saved() {
    not_saved(
        &install_runs("mkdir -p dist\necho x > dist/out.js\n", true),
        "dist/out.js",
    );
}

#[test]
fn an_install_that_writes_only_node_modules_is_saved() {
    let f = fixture(IN_JOB);
    f.commit(".gitignore", "node_modules\ndist\n");
    let notes = f.run(&[]).notes();
    assert!(notes.contains("node_modules cache: saved"), "{notes}");
    assert_eq!(f.entries(), 1);
}

#[test]
fn a_native_addon_of_the_package_runs_the_install() {
    let f = fixture(IN_JOB);
    f.commit("binding.gyp", "{}\n");
    let notes = always_installs(&f, &[]);
    assert!(
        notes.contains("node_modules cache: not used (binding.gyp: the install builds it)"),
        "{notes}"
    );
}

#[test]
fn a_dependency_of_the_checkout_runs_the_install() {
    let f = fixture(IN_JOB);
    f.commit(
        "package.json",
        "{\"name\": \"fx\", \"dependencies\": {\"shared\": \"file:../shared\"}}\n",
    );
    let notes = always_installs(&f, &[]);
    assert!(
        notes.contains("its dependency shared is file:../shared, not a package"),
        "{notes}"
    );
}

#[test]
fn the_variable_turns_the_cache_off() {
    let f = fixture(IN_JOB);
    let notes = always_installs(&f, &[("LOCAL_CI_NO_NODE_CACHE", "1")]);
    assert!(!notes.contains("node_modules cache"), "{notes}");
    assert!(!f.cache().join("node_modules").exists());
}
