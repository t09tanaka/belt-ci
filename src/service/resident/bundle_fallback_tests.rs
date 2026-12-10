//! Spec 6 and 11 (`blob_put`): the bundle of a Git source that a worker keeps refusing with
//! `bundle_base_missing` is built again on the whole history, and the number
//! of bundles one transfer builds stays bounded.
use super::tests::delivery_resident;
use super::*;
use crate::error::{ApiError, ConflictReason};
use crate::source::{CaptureParams, SourceRequest};
use crate::wire::*;

/// A repository with two commits; the parent of `HEAD` is returned.
fn repository(dir: &Path) -> String {
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .args([
                "-c",
                "user.name=test",
                "-c",
                "user.email=test@example.invalid",
            ])
            .args([
                "-c",
                "commit.gpgsign=false",
                "-c",
                "init.defaultBranch=main",
            ])
            .args(args)
            .current_dir(dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}: {out:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    std::fs::create_dir_all(dir).unwrap();
    git(&["init", "-q"]);
    std::fs::write(dir.join("file"), "first").unwrap();
    git(&["add", "file"]);
    git(&["commit", "-q", "-m", "first"]);
    let parent = git(&["rev-parse", "HEAD"]);
    std::fs::write(dir.join("file"), "second").unwrap();
    git(&["commit", "-q", "-am", "second"]);
    parent
}

/// The prerequisite commits a bundle names in its header (`-<commit>`).
fn prerequisites(bundle: &[u8]) -> Vec<String> {
    bundle
        .split(|b| *b == b'\n')
        .skip(1)
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.strip_prefix(b"-"))
        .map(|line| String::from_utf8_lossy(&line[..40]).into_owned())
        .collect()
}

/// Send the source of a two-commit repository to a peer that names the
/// parent commit as held every time it is asked, and refuses every bundle
/// that `refuses` says no to with `bundle_base_missing`. The bundles the peer
/// received whole, in order, and the outcome of the transfer.
async fn transfer(refuses: fn(&[u8]) -> bool) -> (String, Vec<Vec<u8>>, anyhow::Result<()>) {
    let root = crate::test_tmp::tempdir().unwrap();
    let resident = delivery_resident(root.path()).await;
    let parent = repository(&root.path().join("repo"));
    let captured = crate::source::capture_for_run(
        &resident.captured.env,
        &resident.captured.sources,
        &RunId::generate(),
        &SourceRequest::Commit {
            dir: root.path().join("repo"),
            rev: "HEAD".into(),
        },
        &CaptureParams::default(),
    )
    .unwrap();
    let source = captured.manifest.source_id;
    let (link, worker) = UnixStream::pair().unwrap();
    let identity = crate::worker::serve::identity(&resident.agent).unwrap();
    let group_keys = crate::group::load_keys(&resident.agent.config().group_key_path).unwrap();
    let cluster = resident.client.cluster_id.clone();
    let server_cluster = cluster.clone();
    let held = parent.clone();
    let peer = tokio::spawn(async move {
        let mut accepted = crate::protocol::session::accept(
            Io::from_stream(worker),
            crate::protocol::session::ServerConfig::new(server_cluster, identity, group_keys),
        )
        .await
        .unwrap();
        let (mut bundle, mut bundles, mut published) = (vec![], vec![], false);
        while let Some(inbound) = accepted.incoming.next().await {
            let response = match inbound.request {
                // The files of the source are all held; the bundle decides.
                crate::wire::Request::BlobVerify(ref verify) => {
                    Response::BlobVerify(BlobVerifyResponse {
                        schema_version: SchemaVersion::CURRENT,
                        ready: published,
                        bundle_needed: !published && verify.blobs.is_empty(),
                        have: vec![RepositoryHave {
                            repository_id: "repo".into(),
                            commits: vec![held.clone()],
                        }],
                        present: verify.blobs.iter().map(|b| b.digest.clone()).collect(),
                        missing: vec![],
                        corrupt: vec![],
                    })
                }
                crate::wire::Request::BlobPut(ref put) => {
                    let received = put.offset + put.data.0.len() as u64;
                    let complete = received == put.total_size;
                    if matches!(put.kind, SourceBlobKind::Bundle) {
                        bundle.truncate(put.offset as usize);
                        bundle.extend_from_slice(&put.data.0);
                        if complete {
                            bundles.push(std::mem::take(&mut bundle));
                            if refuses(bundles.last().unwrap()) {
                                let refusal = ApiError::conflict(
                                    ConflictReason::BundleBaseMissing {
                                        have: vec![held.clone()],
                                    },
                                    "the bundle is built on commits this worker does not hold",
                                );
                                inbound.responder.fail(refusal).await.unwrap();
                                continue;
                            }
                            published = true;
                        }
                    }
                    Response::BlobPut(BlobPutResponse {
                        schema_version: SchemaVersion::CURRENT,
                        digest: put.digest.clone(),
                        received,
                        complete,
                    })
                }
                ref other => panic!("unexpected request {other:?}"),
            };
            inbound.responder.respond(response).await.unwrap();
        }
        bundles
    });
    let client = connect(
        Io::from_stream(link),
        ClientConfig::new(
            cluster,
            resident.coordinator.store().coordinator_id().clone(),
            resident.coordinator.epoch(),
            resident.coordinator.membership().unwrap(),
        ),
    )
    .await
    .unwrap()
    .client;
    let (_stop, stop) = watch::channel(false);
    let ownership = Arc::new(Mutex::new(())).lock_owned().await;
    let attempt = super::super::forward::source_timed(
        &client,
        resident.coordinator.epoch(),
        resident.captured.sources.clone(),
        &source,
        resident.captured.env.clone(),
        stop,
        ownership,
        false,
    )
    .await;
    drop(client);
    let bundles = tokio::time::timeout(Duration::from_secs(10), peer)
        .await
        .unwrap()
        .unwrap();
    (parent, bundles, attempt.outcome)
}

/// The worker names the same commit again after refusing the bundle built on
/// it: the next bundle carries the whole history, and the worker takes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bundle_refused_on_the_same_commits_is_built_again_on_the_whole_history() {
    let (parent, bundles, outcome) = transfer(|b| !prerequisites(b).is_empty()).await;
    outcome.unwrap();
    assert_eq!(bundles.len(), 2);
    assert_eq!(prerequisites(&bundles[0]), vec![parent]);
    assert!(prerequisites(&bundles[1]).is_empty());
}

/// A worker that refuses even the whole history still ends the transfer
/// after the first bundle and two rebuilds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_refusing_the_whole_history_ends_the_transfer_at_the_rebuild_limit() {
    let (parent, bundles, outcome) = transfer(|_| true).await;
    let error = outcome.unwrap_err();
    assert!(
        format!("{error:#}").contains("source bundle rebuild limit reached"),
        "{error:#}"
    );
    assert_eq!(bundles.len(), 3);
    assert_eq!(prerequisites(&bundles[0]), vec![parent]);
    assert!(bundles[1..].iter().all(|b| prerequisites(b).is_empty()));
}
