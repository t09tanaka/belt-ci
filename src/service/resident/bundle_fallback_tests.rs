//! Spec 6 and 11 (`blob_put`): the bundle of a Git source that a worker keeps refusing with
//! `bundle_base_missing` is built again on the whole history, and the number
//! of bundles one transfer builds stays bounded.
use super::tests::delivery_resident;
use super::*;
use crate::error::{ApiError, ConflictReason};
use crate::source::{CaptureParams, SourceRequest};
use crate::wire::*;

/// A repository with two commits and `files` more files in the second;
/// the parent of `HEAD` is returned.
fn repository(dir: &Path, files: usize) -> String {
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
    for i in 0..files {
        std::fs::write(dir.join(format!("more{i}")), format!("more {i}")).unwrap();
    }
    git(&["add", "."]);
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

/// A resident with the source of a repository (see [`repository`])
/// captured: the resident, the parent of `HEAD`, the source.
async fn captured(
    root: &Path,
    files: usize,
) -> (super::super::resident::Resident, String, SourceId) {
    let resident = delivery_resident(root).await;
    let parent = repository(&root.join("repo"), files);
    let captured = crate::source::capture_for_run(
        &resident.captured.env,
        &resident.captured.sources,
        &RunId::generate(),
        &SourceRequest::Commit {
            dir: root.join("repo"),
            rev: "HEAD".into(),
        },
        &CaptureParams::default(),
    )
    .unwrap();
    (resident, parent, captured.manifest.source_id)
}

/// How a fake worker answers a whole bundle.
#[derive(Clone, Copy)]
enum Answer {
    Takes,
    /// `bundle_base_missing`, when the function says so of the bundle.
    BaseMissing(fn(&[u8]) -> bool),
    /// `INVALID_INPUT`: the bundle does not unpack.
    Broken,
}

/// What a fake worker received: the bundles it received whole, in order,
/// and the number of files each `blob_verify` asked about.
struct Seen {
    bundles: Vec<Vec<u8>>,
    verifies: Vec<usize>,
}

/// A fake worker on a link of its own to `resident`, which names `held` as
/// held every time it is asked and holds every file of the source; it
/// answers nothing before `gate` opens (when there is one).
async fn peer(
    resident: &super::super::resident::Resident,
    held: String,
    answer: Answer,
    gate: Option<tokio::sync::oneshot::Receiver<()>>,
) -> (crate::protocol::Client, tokio::task::JoinHandle<Seen>) {
    let (link, worker) = UnixStream::pair().unwrap();
    let identity = crate::worker::serve::identity(&resident.agent).unwrap();
    let group_keys = crate::group::load_keys(&resident.agent.config().group_key_path).unwrap();
    let cluster = resident.client.cluster_id.clone();
    let server_cluster = cluster.clone();
    let peer = tokio::spawn(async move {
        let mut accepted = crate::protocol::session::accept(
            Io::from_stream(worker),
            crate::protocol::session::ServerConfig::new(server_cluster, identity, group_keys),
        )
        .await
        .unwrap();
        let mut gate = gate;
        let (mut bundle, mut published) = (vec![], false);
        let mut seen = Seen {
            bundles: vec![],
            verifies: vec![],
        };
        while let Some(inbound) = accepted.incoming.next().await {
            if let Some(gate) = gate.take() {
                gate.await.unwrap();
            }
            let response = match inbound.request {
                // The files of the source are all held; the bundle decides.
                crate::wire::Request::BlobVerify(ref verify) => {
                    seen.verifies.push(verify.blobs.len());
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
                            seen.bundles.push(std::mem::take(&mut bundle));
                            let refusal = match answer {
                                Answer::BaseMissing(refuses)
                                    if refuses(seen.bundles.last().unwrap()) =>
                                {
                                    Some(ApiError::conflict(
                                        ConflictReason::BundleBaseMissing {
                                            have: vec![held.clone()],
                                        },
                                        "the bundle is built on commits this worker does not hold",
                                    ))
                                }
                                Answer::Broken => Some(ApiError::new(
                                    crate::error::ErrorCode::InvalidInput,
                                    "the bundle is refused: it does not unpack",
                                )),
                                _ => None,
                            };
                            if let Some(refusal) = refusal {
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
        seen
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
    (client, peer)
}

/// One delivery attempt of `source` over `client`, as the delivery loop
/// makes it (the resident's transfer hold shared, its export slot).
async fn send(
    resident: &super::super::resident::Resident,
    client: &crate::protocol::Client,
    source: &SourceId,
    unready: bool,
) -> crate::service::forward::Attempt {
    let (_stop, stop) = watch::channel(false);
    let ownership =
        super::super::forward::Local::Shared(resident.captured.transfer.clone().read_owned().await);
    super::super::forward::source_timed(
        client,
        resident.coordinator.epoch(),
        resident.captured.sources.clone(),
        source,
        resident.captured.env.clone(),
        stop,
        ownership,
        resident.captured.exports.clone(),
        unready,
    )
    .await
}

/// The peer's end, once the link is dropped.
async fn seen(peer: tokio::task::JoinHandle<Seen>) -> Seen {
    tokio::time::timeout(Duration::from_secs(10), peer)
        .await
        .unwrap()
        .unwrap()
}

/// Send the source of a two-commit repository to a peer that names the
/// parent commit as held every time it is asked, and refuses every bundle
/// that `refuses` says no to with `bundle_base_missing`. The bundles the peer
/// received whole, in order, and the outcome of the transfer.
async fn transfer(refuses: fn(&[u8]) -> bool) -> (String, Vec<Vec<u8>>, anyhow::Result<()>) {
    let root = crate::test_tmp::tempdir().unwrap();
    let (resident, parent, source) = captured(root.path(), 0).await;
    let (client, peer) = peer(
        &resident,
        parent.clone(),
        Answer::BaseMissing(refuses),
        None,
    )
    .await;
    let attempt = send(&resident, &client, &source, false).await;
    drop(client);
    (parent, seen(peer).await.bundles, attempt.outcome)
}

/// The bundle files the store keeps, with the inode of each (a file made
/// again has another).
fn kept_bundles(resident: &super::super::resident::Resident) -> Vec<(String, u64)> {
    use std::os::unix::fs::MetadataExt;
    let dir = resident.captured.sources.root().join("bundles");
    let mut out: Vec<(String, u64)> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .map(|e| e.unwrap())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".bundle"))
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                e.metadata().unwrap().ino(),
            )
        })
        .collect();
    out.sort();
    out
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

/// An attempt whose caller has just heard that the source is not ready does
/// not ask that again; one whose caller did not ask does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_does_not_ask_again_what_its_caller_was_just_told() {
    let root = crate::test_tmp::tempdir().unwrap();
    let (resident, parent, source) = captured(root.path(), 0).await;
    for unready in [false, true] {
        let (client, peer) = peer(&resident, parent.clone(), Answer::Takes, None).await;
        send(&resident, &client, &source, unready)
            .await
            .outcome
            .unwrap();
        drop(client);
        let verifies = seen(peer).await.verifies;
        // (the files, then the bundle, then whether it is all there)
        let asked: &[usize] = if unready { &[1, 0, 0] } else { &[0, 1, 0, 0] };
        assert_eq!(verifies, asked, "unready: {unready}");
    }
}

/// The files of a source are asked about in one question up to the
/// worker's limit, not in questions of 256.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_files_of_a_source_are_asked_about_in_one_question() {
    let root = crate::test_tmp::tempdir().unwrap();
    let (resident, parent, source) = captured(root.path(), 300).await;
    let (client, peer) = peer(&resident, parent, Answer::Takes, None).await;
    send(&resident, &client, &source, true)
        .await
        .outcome
        .unwrap();
    drop(client);
    let verifies = seen(peer).await.verifies;
    assert_eq!(
        verifies.iter().filter(|n| **n > 0).count(),
        1,
        "{verifies:?}"
    );
    assert_eq!(verifies[0], 301);
}

/// Two workers get the source at once: the one that is slow to answer does
/// not hold up the other, and the bundle both need is made once (the second
/// is sent the file the first one's export wrote) and kept afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_workers_get_the_source_at_once_and_one_bundle_is_made_for_both() {
    let root = crate::test_tmp::tempdir().unwrap();
    let (resident, parent, source) = captured(root.path(), 0).await;
    let (open, gate) = tokio::sync::oneshot::channel();
    let (slow, slow_peer) = peer(&resident, parent.clone(), Answer::Takes, Some(gate)).await;
    let (fast, fast_peer) = peer(&resident, parent.clone(), Answer::Takes, None).await;
    let resident = Arc::new(resident);
    let held = tokio::spawn({
        let (resident, source) = (resident.clone(), source.clone());
        async move { send(&resident, &slow, &source, false).await.outcome }
    });
    // (the slow worker's attempt holds the transfer shared and waits for
    // its answer meanwhile)
    tokio::time::timeout(
        Duration::from_secs(30),
        send(&resident, &fast, &source, false),
    )
    .await
    .expect("a delivery to one worker waits for none to another")
    .outcome
    .unwrap();
    let made = kept_bundles(&resident);
    assert_eq!(made.len(), 1, "{made:?}");
    open.send(()).unwrap();
    held.await.unwrap().unwrap();
    assert_eq!(kept_bundles(&resident), made, "sent again, not made again");
    drop(fast);
    let (fast, slow) = (seen(fast_peer).await, seen(slow_peer).await);
    assert_eq!(fast.bundles.len(), 1);
    assert_eq!(fast.bundles, slow.bundles);
    assert_eq!(prerequisites(&fast.bundles[0]), vec![parent]);
}

/// A bundle the worker refuses (it does not unpack) is not kept, so the
/// next transfer makes it anew; a bundle that was taken is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_bundle_is_not_sent_again() {
    let root = crate::test_tmp::tempdir().unwrap();
    let (resident, parent, source) = captured(root.path(), 0).await;
    let (client, peer_end) = peer(&resident, parent.clone(), Answer::Broken, None).await;
    let error = send(&resident, &client, &source, false)
        .await
        .outcome
        .unwrap_err();
    assert!(
        format!("{error:#}").contains("does not unpack"),
        "{error:#}"
    );
    drop(client);
    assert_eq!(seen(peer_end).await.bundles.len(), 1);
    assert!(kept_bundles(&resident).is_empty());
    let (client, peer_end) = peer(&resident, parent, Answer::Takes, None).await;
    send(&resident, &client, &source, false)
        .await
        .outcome
        .unwrap();
    drop(client);
    assert_eq!(seen(peer_end).await.bundles.len(), 1);
    assert_eq!(kept_bundles(&resident).len(), 1);
}
