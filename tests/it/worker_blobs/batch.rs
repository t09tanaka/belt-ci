//! `blob_put_batch`: several whole small files of a source in one request.

use super::*;
use belt::protocol::transport::duplex_pair;

impl Fx {
    /// A directory of `n` small files, each with its own content.
    fn many_files(&self, name: &str, n: usize) -> Parcel {
        let dir = self.path(name);
        std::fs::create_dir_all(&dir).unwrap();
        for i in 0..n {
            std::fs::write(
                dir.join(format!("f{i:03}.txt")),
                format!("file number {i}\n").repeat(10 + i),
            )
            .unwrap();
        }
        self.capture(&SourceRequest::Directory { dir })
    }
}

fn object(bytes: &[u8]) -> BlobBatchObject {
    BlobBatchObject {
        digest: Digest::of_bytes(bytes),
        data: Bytes(bytes.to_vec()),
    }
}

fn batch_request(source: &SourceId, objects: Vec<BlobBatchObject>) -> BlobPutBatchRequest {
    BlobPutBatchRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        coordinator_epoch: CoordinatorEpoch(1),
        source_id: source.clone(),
        objects,
    }
}

fn put_batch(
    sink: &dyn BlobSink,
    l: &BlobLimits,
    source: &SourceId,
    objects: Vec<BlobBatchObject>,
) -> Result<BlobPutBatchResponse, ApiError> {
    sink.put_batch(l, &batch_request(source, objects))
}

fn objects_of(p: &Parcel) -> Vec<BlobBatchObject> {
    p.blobs.values().map(|b| object(b)).collect()
}

fn send_manifests(sink: &dyn BlobSink, l: &BlobLimits, p: &Parcel) {
    for m in &p.manifests {
        assert!(put_all(sink, l, &p.source, Manifest, m).unwrap().complete);
    }
}

fn ready(sink: &dyn BlobSink, l: &BlobLimits, p: &Parcel) -> bool {
    verify(sink, l, &p.source, p.refs()).ready
}

#[test]
fn a_batch_round_trip_takes_every_object_and_publishes_the_source() {
    let f = fx();
    let p = f.many_files("many", 40);
    assert_eq!(p.blobs.len(), 40);
    let l = limits();
    let m = f.machine();
    let sink = m.blobs().unwrap();
    send_manifests(sink, &l, &p);
    let all = objects_of(&p);
    let (first, rest) = all.split_at(25);
    let r = put_batch(sink, &l, &p.source, first.to_vec()).unwrap();
    assert!(!r.complete, "15 files are still to come");
    assert_eq!(r.results.len(), 25);
    for (result, o) in r.results.iter().zip(first) {
        assert_eq!((&result.digest, result.accepted), (&o.digest, true));
        assert_eq!(result.reason, None);
    }
    // what was taken waits whole, none of it part-way
    let staged = f.staged(&p.source);
    assert!(staged.iter().all(|n| !n.contains(".part")), "{staged:?}");
    let v = verify(sink, &l, &p.source, p.refs());
    assert_eq!(v.present.len(), 1 + 25, "the manifest and the 25 files");
    assert!(!v.ready);
    // the last of them makes the source whole, in the same request
    let r = put_batch(sink, &l, &p.source, rest.to_vec()).unwrap();
    assert!(r.complete);
    assert!(r.results.iter().all(|r| r.accepted));
    assert!(ready(sink, &l, &p));
    for hash in p.blobs.keys() {
        assert!(f.worker_store().has_blob(hash), "{hash}");
    }
    // a batch for a source that is whole is taken, as one chunk is
    let again = put_batch(sink, &l, &p.source, first.to_vec()).unwrap();
    assert!(again.complete && again.results.iter().all(|r| r.accepted));
}

#[test]
fn one_object_with_the_wrong_bytes_is_refused_alone() {
    let f = fx();
    let p = f.many_files("bad", 10);
    let l = limits();
    let m = f.machine();
    let sink = m.blobs().unwrap();
    send_manifests(sink, &l, &p);
    let mut objects = objects_of(&p);
    let bad = 4;
    let honest = objects[bad].clone();
    objects[bad].data.0[0] ^= 0xff;
    let r = put_batch(sink, &l, &p.source, objects.clone()).unwrap();
    assert!(!r.complete);
    for (i, result) in r.results.iter().enumerate() {
        assert_eq!(result.digest, objects[i].digest);
        assert_eq!(result.accepted, i != bad, "object {i}");
    }
    assert!(r.results[bad]
        .reason
        .as_deref()
        .unwrap()
        .contains("do not have that digest"));
    // it left nothing behind: not whole, not part-way
    let v = verify(sink, &l, &p.source, p.refs());
    assert_eq!(v.present.len(), 1 + 9);
    let held = v
        .missing
        .iter()
        .find(|m| m.digest == honest.digest)
        .expect("listed as missing");
    assert_eq!(held.received, 0);
    // sent again with the right bytes (alone), it completes the source
    let r = put_batch(sink, &l, &p.source, vec![honest]).unwrap();
    assert!(r.complete && r.results[0].accepted);
    assert!(ready(sink, &l, &p));
}

#[test]
fn an_object_no_manifest_names_is_refused_alone() {
    let f = fx();
    let p = f.many_files("stranger", 3);
    let l = limits();
    let m = f.machine();
    let sink = m.blobs().unwrap();
    send_manifests(sink, &l, &p);
    let mut objects = objects_of(&p);
    objects.insert(1, object(b"a file of nobody's source"));
    let r = put_batch(sink, &l, &p.source, objects).unwrap();
    let accepted: Vec<bool> = r.results.iter().map(|r| r.accepted).collect();
    assert_eq!(accepted, [true, false, true, true]);
    assert!(r.results[1]
        .reason
        .as_deref()
        .unwrap()
        .contains("no manifest"));
    assert!(r.complete, "the three that are named are all of the source");
}

#[test]
fn a_batch_that_was_cut_resumes_with_only_the_missing_objects() {
    let f = fx();
    let p = f.many_files("cut", 30);
    let l = limits();
    let all = objects_of(&p);
    {
        let m = f.machine();
        let sink = m.blobs().unwrap();
        send_manifests(sink, &l, &p);
        // the first batch got through; the second never reached the worker
        let r = put_batch(sink, &l, &p.source, all[..12].to_vec()).unwrap();
        assert!(r.results.iter().all(|r| r.accepted));
        // (an earlier chunked upload of one of the others stopped part-way)
        let (_, big) = p.blobs.iter().nth(20).unwrap();
        let r = put_part(sink, &l, &p.source, Content, big, 0, 50).unwrap();
        assert_eq!((r.received, r.complete), (50, false));
    }
    // another process, another connection: what is held is asked for
    let m = f.machine();
    let sink = m.blobs().unwrap();
    let v = verify(sink, &l, &p.source, p.refs());
    let present: BTreeSet<_> = v.present.iter().collect();
    let missing: Vec<&BlobProgress> = v.missing.iter().collect();
    assert_eq!(missing.len(), 30 - 12);
    let expected: Vec<&BlobBatchObject> = all
        .iter()
        .filter(|o| !present.contains(&o.digest))
        .collect();
    // exactly the ones that were not in the first batch (and the manifest is not "missing")
    let first: BTreeSet<_> = all[..12].iter().map(|o| &o.digest).collect();
    assert!(expected.iter().all(|o| !first.contains(&o.digest)));
    assert_eq!(expected.len(), 18);
    let resend: Vec<BlobBatchObject> = expected.into_iter().cloned().collect();
    let r = put_batch(sink, &l, &p.source, resend).unwrap();
    assert!(r.complete && r.results.iter().all(|r| r.accepted));
    assert!(ready(sink, &l, &p));
    // the object that was part-way came out whole and right
    let (hash, bytes) = p.blobs.iter().nth(20).unwrap();
    assert_eq!(
        std::fs::read(
            f.worker_store()
                .root()
                .join("objects")
                .join(&hash[..2])
                .join(hash)
        )
        .unwrap(),
        *bytes
    );
}

#[test]
fn the_size_of_a_batch_is_bounded_by_the_worker() {
    let f = fx();
    let p = f.many_files("bounds", 3);
    let l = limits();
    let m = f.machine();
    let sink = m.blobs().unwrap();
    let invalid = |r: Result<BlobPutBatchResponse, ApiError>| r.unwrap_err().code;
    // nothing, or the same object twice
    assert_eq!(
        invalid(put_batch(sink, &l, &p.source, vec![])),
        ErrorCode::InvalidInput
    );
    let one = object(b"x");
    assert_eq!(
        invalid(put_batch(sink, &l, &p.source, vec![one.clone(), one])),
        ErrorCode::InvalidInput
    );
    // more than 64 objects
    let many: Vec<_> = (0..65)
        .map(|i| object(format!("o{i}").as_bytes()))
        .collect();
    assert_eq!(
        invalid(put_batch(sink, &l, &p.source, many)),
        ErrorCode::InvalidInput
    );
    // 64 are not too many (they are no one's files here, so refused one by
    // one, after the manifest the worker waits for)
    let sixty_four: Vec<_> = (0..64)
        .map(|i| object(format!("o{i}").as_bytes()))
        .collect();
    assert_eq!(
        invalid(put_batch(sink, &l, &p.source, sixty_four.clone())),
        ErrorCode::Conflict,
        "the manifest comes first"
    );
    // exactly 1 MiB of content is within the bound (the manifest still has
    // to come first), one byte more is not
    let chunk = |i: u8, n: usize| object(&vec![i; n]);
    let exact: Vec<_> = (0..8).map(|i| chunk(i, 128 * 1024)).collect();
    assert_eq!(
        invalid(put_batch(sink, &l, &p.source, exact)),
        ErrorCode::Conflict
    );
    let mut over: Vec<_> = (0..8).map(|i| chunk(i, 128 * 1024)).collect();
    over[7] = chunk(7, 128 * 1024 + 1);
    assert_eq!(
        invalid(put_batch(sink, &l, &p.source, over)),
        ErrorCode::InvalidInput
    );
    // more than 1 MiB of content
    let big: Vec<_> = (0..5).map(|i| object(&vec![i as u8; 300 * 1024])).collect();
    assert_eq!(
        invalid(put_batch(sink, &l, &p.source, big)),
        ErrorCode::InvalidInput
    );
    send_manifests(sink, &l, &p);
    let r = put_batch(sink, &l, &p.source, sixty_four).unwrap();
    assert!(r.results.iter().all(|r| !r.accepted));
    // nothing of what was refused is kept
    assert!(f.staged(&p.source).iter().all(|n| !n.contains("parts")));
}

#[test]
fn a_worker_that_lets_few_files_be_part_way_still_takes_a_whole_batch() {
    let f = fx();
    let p = f.many_files("few", 12);
    // (two part-way files at most: a group of one is written, made durable
    // and made whole before the next is started)
    let l = BlobLimits {
        max_partials: 2,
        ..limits()
    };
    let m = f.machine();
    let sink = m.blobs().unwrap();
    send_manifests(sink, &l, &p);
    let r = put_batch(sink, &l, &p.source, objects_of(&p)).unwrap();
    assert!(r.complete && r.results.iter().all(|r| r.accepted));
    assert!(ready(sink, &l, &p));
}

/// The part-way files a batch finds (listed once for the batch, not once
/// per file) count against the limit with the ones it makes, and the one
/// of a blob of the batch under another size is put away.
#[test]
fn a_batch_counts_the_part_way_files_it_found_and_puts_away_a_stale_one() {
    let f = fx();
    let p = f.many_files("found", 4);
    let l = BlobLimits {
        max_partials: 2,
        ..limits()
    };
    let m = f.machine();
    let sink = m.blobs().unwrap();
    send_manifests(sink, &l, &p);
    let all = objects_of(&p);
    let parts = f.incoming(&p.source).join("parts");
    let part = |o: &BlobBatchObject, size: u64| {
        let hex = o.digest.as_str().strip_prefix("sha256:").unwrap();
        parts.join(staged_name(Content, hex, size, false))
    };
    // two part-way files of no blob of the batch: nothing may start
    std::fs::create_dir_all(&parts).unwrap();
    let strangers = [object(b"one stranger"), object(b"another stranger")];
    for s in &strangers {
        std::fs::write(part(s, s.data.0.len() as u64), b"x").unwrap();
    }
    let err = put_batch(sink, &l, &p.source, all.clone()).unwrap_err();
    assert_eq!(err.code, ErrorCode::Overloaded);
    // one of them gone, and one of the first object under another size:
    // that one is put away, so files start one at a time again
    std::fs::remove_file(part(&strangers[1], strangers[1].data.0.len() as u64)).unwrap();
    let stale = part(&all[0], all[0].data.0.len() as u64 + 7);
    std::fs::write(&stale, b"x").unwrap();
    let r = put_batch(sink, &l, &p.source, all).unwrap();
    assert!(r.complete && r.results.iter().all(|r| r.accepted));
    assert!(!stale.exists());
    assert!(ready(sink, &l, &p));
}

#[test]
fn a_batch_that_fails_in_a_later_group_answers_for_what_was_taken() {
    let f = fx();
    let p = f.many_files("later", 6);
    // groups of two
    let l = BlobLimits {
        max_partials: 4,
        ..limits()
    };
    let m = f.machine();
    let sink = m.blobs().unwrap();
    send_manifests(sink, &l, &p);
    let all = objects_of(&p);
    let plug = |o: &BlobBatchObject| {
        let hex = o.digest.as_str().strip_prefix("sha256:").unwrap();
        f.incoming(&p.source).join("parts").join(staged_name(
            Content,
            hex,
            o.data.0.len() as u64,
            false,
        ))
    };
    // a directory where the part of the first object would be written: that
    // object cannot be taken, and no other error is as plain
    std::fs::create_dir_all(plug(&all[0])).unwrap();
    let err = put_batch(sink, &l, &p.source, all.clone()).unwrap_err();
    assert_eq!(
        err.code,
        ErrorCode::Internal,
        "nothing was taken: the error is the answer"
    );
    std::fs::remove_dir(plug(&all[0])).unwrap();
    // the second of the second group (the fourth object) fails
    std::fs::create_dir_all(plug(&all[3])).unwrap();
    let r = put_batch(sink, &l, &p.source, all.clone()).unwrap();
    assert!(!r.complete);
    let taken: Vec<bool> = r.results.iter().map(|r| r.accepted).collect();
    assert_eq!(taken, [true, true, false, false, false, false]);
    for r in &r.results[2..] {
        assert!(
            r.reason.as_deref().unwrap().starts_with("not taken"),
            "{r:?}"
        );
    }
    // group one is whole; group two (whose first part was written) left no
    // part-way file behind
    let parts: Vec<_> = std::fs::read_dir(f.incoming(&p.source).join("parts"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(parts, [plug(&all[3])]);
    // the next try, with the way clear, takes what is missing and finishes
    std::fs::remove_dir(plug(&all[3])).unwrap();
    let v = verify(sink, &l, &p.source, p.refs());
    assert_eq!(v.present.len(), 1 + 2, "the manifest and group one");
    let r = put_batch(sink, &l, &p.source, all).unwrap();
    assert!(r.complete && r.results.iter().all(|r| r.accepted));
    assert!(ready(sink, &l, &p));
}

#[test]
fn a_published_source_refuses_an_object_that_is_not_in_the_store() {
    let f = fx();
    let p = f.many_files("published", 3);
    let l = limits();
    let m = f.machine();
    let sink = m.blobs().unwrap();
    send_manifests(sink, &l, &p);
    assert!(
        put_batch(sink, &l, &p.source, objects_of(&p))
            .unwrap()
            .complete
    );
    let mut objects = objects_of(&p);
    objects.push(object(b"nobody sent this"));
    let r = put_batch(sink, &l, &p.source, objects).unwrap();
    assert!(r.complete);
    let taken: Vec<bool> = r.results.iter().map(|r| r.accepted).collect();
    assert_eq!(taken, [true, true, true, false]);
    assert!(r.results[3]
        .reason
        .as_deref()
        .unwrap()
        .contains("no manifest"));
}

#[test]
fn an_object_whose_size_is_not_the_one_the_manifest_gives_is_refused_alone() {
    let f = fx();
    let p = f.many_files("size", 4);
    let l = limits();
    let m = f.machine();
    let sink = m.blobs().unwrap();
    send_manifests(sink, &l, &p);
    let mut objects = objects_of(&p);
    // the digest of a named file over bytes of another length
    objects[2].data.0.push(b'x');
    let r = put_batch(sink, &l, &p.source, objects).unwrap();
    let taken: Vec<bool> = r.results.iter().map(|r| r.accepted).collect();
    assert_eq!(taken, [true, true, false, true]);
    assert!(r.results[2]
        .reason
        .as_deref()
        .unwrap()
        .contains("another size"));
    assert!(!r.complete);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_goes_over_a_connection_that_agreed_and_a_peer_without_it_is_not_sent_one() {
    let f = fx();
    let p = f.many_files("wire", 20);
    let agent = f.start();
    let c = f.connect(&agent).await;
    assert!(c.blob_batch(), "this build offers blob_batch_v1");
    for m in &p.manifests {
        let r = Request::BlobPut(BlobPutRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            coordinator_epoch: CoordinatorEpoch(1),
            source_id: p.source.clone(),
            kind: Manifest,
            digest: Digest::of_bytes(m),
            total_size: m.len() as u64,
            offset: 0,
            data: Bytes(m.clone()),
        });
        call(&c, r).await.unwrap();
    }
    let r = belt::protocol::transfer::put_blob_batch(
        &c,
        CoordinatorEpoch(1),
        &p.source,
        objects_of(&p),
        T,
    )
    .await
    .unwrap();
    assert!(r.complete && r.results.iter().all(|r| r.accepted));
    assert!(verify_over(&c, &p).await.ready);
    // a coordinator of an epoch older than the worker has seen is refused
    // for the whole batch, as for any `blob_put`
    // (it has seen epoch 5 once an attempt was submitted under it)
    let submit = Request::SubmitAttempt(
        SubmitAttemptRequest::new(
            RequestId::generate(),
            CoordinatorEpoch(5),
            AttemptId::generate(),
            payload(&p, "true"),
        )
        .unwrap(),
    );
    call(&c, submit).await.unwrap();
    let mut stale = batch_request(&SourceId::generate(), vec![object(b"x")]);
    stale.coordinator_epoch = CoordinatorEpoch(4);
    let err = call(&c, Request::BlobPutBatch(stale)).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::StaleEpoch);
    // a connection that did not offer the feature does not agree on it
    let (a, b) = duplex_pair(64 * 1024);
    tokio::spawn(serve_connection(
        agent.clone(),
        b,
        f.cluster.clone(),
        Arc::new(Semaphore::new(64)),
    ));
    let mut cfg = client_cfg(&f.cluster);
    cfg.features.retain(|v| v != BLOB_BATCH_FEATURE);
    let old = connect(a, cfg).await.unwrap().client;
    assert!(!old.blob_batch());
}

/// Times each step of delivering a large synthetic directory to a worker's
/// sink in the batches the coordinator sends. Runs only with
/// `BELT_DELIVERY_BENCH_FILES=<n>` set (and prints the breakdown).
#[test]
fn delivery_bench_breakdown() {
    let Some(n) = std::env::var("BELT_DELIVERY_BENCH_FILES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
    else {
        return;
    };
    let f = fx();
    let dir = f.path("bench");
    for i in 0..n {
        let sub = dir.join(format!("d{:03}", i % 200));
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(
            sub.join(format!("f{i}.js")),
            noise(i as u64, 4096 + (i % 16) * 1024),
        )
        .unwrap();
    }
    let t = Instant::now();
    let p = f.capture(&SourceRequest::Directory { dir });
    let capture = t.elapsed();
    let l = limits();
    let m = f.machine();
    let sink = m.blobs().unwrap();
    let t = Instant::now();
    send_manifests(sink, &l, &p);
    let manifests = t.elapsed();
    let all = objects_of(&p);
    let (mut put, mut batches, mut last) = (Duration::ZERO, 0, Duration::ZERO);
    for chunk in all.chunks(32) {
        let t = Instant::now();
        let r = put_batch(sink, &l, &p.source, chunk.to_vec()).unwrap();
        last = t.elapsed();
        put += last;
        batches += 1;
        assert!(r.results.iter().all(|r| r.accepted));
    }
    assert!(ready(sink, &l, &p));
    eprintln!(
        "delivery-bench files={n} capture={capture:?} manifests={manifests:?} \
         batches={batches} put_total={put:?} put_avg={:?} last_batch={last:?}",
        put / batches.max(1) as u32
    );
}
