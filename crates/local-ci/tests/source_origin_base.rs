//! The origin base of a source: the submitter's `refs/remotes/origin/<base>`
//! recorded in the manifest, carried to a clone that lacks it, and refused
//! when it is not a plain branch name and commit id.

#![allow(clippy::disallowed_methods)] // the tests build their own commands

mod common;
use local_ci::source::{
    capture_directory, capture_source, export_objects, export_with_basis, import_objects,
    remove_imported_refs, seal_manifest, CaptureOptions, OriginBase, SourceManifest,
};
use local_ci::ExecContext;
use std::path::{Path, PathBuf};
use std::process::Command;

fn git_out(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args([
            "-c",
            "user.email=t@example.com",
            "-c",
            "user.name=t",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "protocol.file.allow=always",
        ])
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim_end().to_string()
}

fn ctx(home: &Path) -> ExecContext {
    let path = common::private_docker_path(home, "/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin");
    ExecContext::new(
        [
            ("PATH", path.as_str()),
            ("HOME", home.to_str().unwrap()),
            ("LOCAL_CI_HOME", home.to_str().unwrap()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect(),
    )
}

/// An origin, the submitter's clone `work` with a commit of its own, and a
/// worker's clone made while `main` was at the first commit.
struct World {
    _tmp: common::Tmp,
    root: PathBuf,
    home: PathBuf,
    work: PathBuf,
    worker: PathBuf,
    /// `main` when both clones were made
    first: String,
}

impl World {
    fn ctx(&self) -> ExecContext {
        ctx(&self.home)
    }

    /// Another clone pushes a commit to `branch` of the origin and `work`
    /// fetches it: `origin/<branch>` is then not in the history of HEAD.
    fn move_origin(&self, branch: &str) -> String {
        let flat = branch.replace('/', "-");
        let other = self.root.join(format!("other-{flat}"));
        let origin = self.root.join("origin.git");
        git_out(
            &self.root,
            &[
                "clone",
                "-q",
                origin.to_str().unwrap(),
                other.to_str().unwrap(),
            ],
        );
        std::fs::write(other.join(format!("{flat}.txt")), "moved\n").unwrap();
        git_out(&other, &["add", "."]);
        git_out(&other, &["commit", "-qm", "moved"]);
        git_out(&other, &["push", "-q", "origin", &format!("HEAD:{branch}")]);
        git_out(&self.work, &["fetch", "-q", "origin"]);
        git_out(&other, &["rev-parse", "HEAD"])
    }

    fn capture(&self, branch: Option<&str>) -> SourceManifest {
        let o = CaptureOptions {
            base: Some("origin/main".into()),
            origin_base: branch.map(str::to_string),
            ..Default::default()
        };
        capture_source(&self.ctx(), &self.work, &o)
            .unwrap()
            .manifest
    }

    fn worker_has(&self, sha: &str) -> bool {
        Command::new("git")
            .args(["cat-file", "-e", &format!("{sha}^{{commit}}")])
            .current_dir(&self.worker)
            .status()
            .unwrap()
            .success()
    }
}

fn world() -> World {
    let tmp = common::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let home = root.join("home");
    let origin = root.join("origin.git");
    std::fs::create_dir_all(&origin).unwrap();
    git_out(&origin, &["init", "-q", "--bare", "-b", "main"]);
    git_out(&root, &["clone", "-q", origin.to_str().unwrap(), "work"]);
    let work = root.join("work");
    std::fs::write(work.join("a.txt"), "a\n").unwrap();
    git_out(&work, &["add", "."]);
    git_out(&work, &["commit", "-qm", "first"]);
    git_out(&work, &["push", "-q", "origin", "HEAD:main"]);
    git_out(&work, &["fetch", "-q"]);
    git_out(&work, &["remote", "set-head", "origin", "main"]);
    let first = git_out(&work, &["rev-parse", "HEAD"]);
    git_out(&root, &["clone", "-q", origin.to_str().unwrap(), "worker"]);
    std::fs::write(work.join("b.txt"), "b\n").unwrap();
    git_out(&work, &["add", "."]);
    git_out(&work, &["commit", "-qm", "mine"]);
    World {
        worker: root.join("worker"),
        _tmp: tmp,
        root,
        home,
        work,
        first,
    }
}

fn bundle_refs(dir: &Path, bundle: &Path) -> Vec<String> {
    git_out(dir, &["bundle", "list-heads", bundle.to_str().unwrap()])
        .lines()
        .filter_map(|l| l.split_once(' ').map(|(_, r)| r.to_string()))
        .collect()
}

fn base_ref(m: &SourceManifest) -> String {
    format!("refs/local-ci/base/{}", m.source_id)
}

/// A manifest without the field is the JSON it was before the field
/// existed, so its digest and source id do not change; with it, both do.
#[test]
fn a_manifest_without_an_origin_base_keeps_its_digest() {
    let w = world();
    let m = w.capture(None);
    assert_eq!(m.origin_base, None);
    let json = serde_json::to_value(&m).unwrap();
    assert!(json.get("origin_base").is_none(), "{json}");
    let back: SourceManifest = serde_json::from_value(json).unwrap();
    assert_eq!(seal_manifest(back.clone()).source_id, m.source_id);
    let with = seal_manifest(SourceManifest {
        origin_base: Some(OriginBase {
            branch: "main".into(),
            commit: w.first.clone(),
            default: true,
        }),
        ..back
    });
    assert_ne!(with.source_id, m.source_id);
}

/// A tip the history of HEAD does not hold goes along under the source's
/// base ref, which the import sets and the removal of the source's refs
/// drops again.
#[test]
fn a_tip_that_head_does_not_hold_rides_in_the_bundle_under_its_own_ref() {
    let w = world();
    let moved = w.move_origin("main");
    let m = w.capture(Some("main"));
    assert_eq!(
        m.origin_base,
        Some(OriginBase {
            branch: "main".into(),
            commit: moved.clone(),
            default: true,
        })
    );
    assert!(!w.worker_has(&moved));
    let bundle = export_objects(&w.ctx(), &m).unwrap();
    assert!(bundle_refs(&w.work, &bundle).contains(&base_ref(&m)));
    import_objects(&w.ctx(), &w.worker, &bundle, &m).unwrap();
    assert_eq!(git_out(&w.worker, &["rev-parse", &base_ref(&m)]), moved);
    remove_imported_refs(&w.ctx(), &w.worker, &m.source_id).unwrap();
    assert_eq!(
        git_out(
            &w.worker,
            &["for-each-ref", "--format=%(refname)", "refs/local-ci/"]
        ),
        ""
    );
}

/// A tip in the history of HEAD needs no ref of its own: it comes along
/// with that history.
#[test]
fn a_tip_that_head_holds_needs_no_ref() {
    let w = world();
    let m = w.capture(Some("main"));
    let ob = m.origin_base.clone().unwrap();
    assert_eq!(ob.commit, w.first);
    let bundle = export_objects(&w.ctx(), &m).unwrap();
    assert!(!bundle_refs(&w.work, &bundle).contains(&base_ref(&m)));
    import_objects(&w.ctx(), &w.worker, &bundle, &m).unwrap();
    assert!(w.worker_has(&ob.commit));
}

/// With a basis the worker already holds the tip: the base ref is still in
/// the bundle (the import is told the commit by its ref), and it imports.
#[test]
fn a_basis_that_covers_the_tip_keeps_its_ref() {
    let w = world();
    let moved = w.move_origin("main");
    git_out(&w.worker, &["fetch", "-q", "origin"]);
    assert!(w.worker_has(&moved));
    let m = w.capture(Some("main"));
    let store = local_ci::source::default_store(&w.ctx()).unwrap();
    let bundle =
        export_with_basis(&w.ctx(), &store, &m, &[moved.clone(), w.first.clone()]).unwrap();
    assert!(bundle_refs(&w.work, &bundle).contains(&base_ref(&m)));
    import_objects(&w.ctx(), &w.worker, &bundle, &m).unwrap();
    assert_eq!(git_out(&w.worker, &["rev-parse", &base_ref(&m)]), moved);
}

/// Only `refs/remotes/origin/<branch>` counts: a missing one, and a local
/// branch of that name without it, record nothing. A branch other than the
/// one `origin/HEAD` names is not the default.
#[test]
fn only_the_remote_tracking_ref_is_taken() {
    let w = world();
    assert_eq!(w.capture(Some("nowhere")).origin_base, None);
    git_out(&w.work, &["branch", "topic"]);
    assert_eq!(w.capture(Some("topic")).origin_base, None);
    assert_eq!(w.capture(Some("../main")).origin_base, None);
    let moved = w.move_origin("release/1");
    let ob = w.capture(Some("release/1")).origin_base.unwrap();
    assert_eq!((ob.commit, ob.default), (moved, false));
}

/// A manifest whose origin base is not a plain branch name and commit id is
/// refused by the export and the import before Git runs; so is one on a
/// directory source.
#[test]
fn a_bad_origin_base_is_refused() {
    let w = world();
    let m = w.capture(Some("main"));
    let bundle = export_objects(&w.ctx(), &m).unwrap();
    let ob = m.origin_base.clone().unwrap();
    for (branch, commit) in [
        ("../x", ob.commit.as_str()),
        ("-x", ob.commit.as_str()),
        ("a/", ob.commit.as_str()),
        ("a//b", ob.commit.as_str()),
        ("a/.b", ob.commit.as_str()),
        ("x.lock", ob.commit.as_str()),
        ("a b", ob.commit.as_str()),
        ("main", "HEAD"),
        ("main", "ABCDEF0123456789ABCDEF0123456789ABCDEF01"),
    ] {
        let bad = seal_manifest(SourceManifest {
            origin_base: Some(OriginBase {
                branch: branch.into(),
                commit: commit.into(),
                default: false,
            }),
            ..m.clone()
        });
        let e = export_objects(&w.ctx(), &bad).unwrap_err();
        assert!(
            format!("{e:#}").contains("not a"),
            "{branch} {commit}: {e:#}"
        );
        assert!(import_objects(&w.ctx(), &w.worker, &bundle, &bad).is_err());
    }
    let long = "b".repeat(256);
    let bad = seal_manifest(SourceManifest {
        origin_base: Some(OriginBase {
            branch: long,
            ..ob.clone()
        }),
        ..m.clone()
    });
    assert!(export_objects(&w.ctx(), &bad).is_err());
    let dir = w.root.join("plain");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("f"), "x").unwrap();
    let d = capture_directory(&w.ctx(), &dir, &CaptureOptions::default())
        .unwrap()
        .manifest;
    let bad = seal_manifest(SourceManifest {
        origin_base: Some(ob),
        ..d
    });
    let e = import_objects(&w.ctx(), &w.worker, &bundle, &bad).unwrap_err();
    assert!(format!("{e:#}").contains("origin base"), "{e:#}");
}
