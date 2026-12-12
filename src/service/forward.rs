//! Chunked immutable source delivery on an independent multiplexed worker link.
use crate::ids::*;
use crate::protocol::{
    transfer::{put_blob_batch, put_blob_reader_as},
    Client,
};
use crate::source::diff::BlobWant;
use crate::source::{
    store::{UploadFile, SMALL_BLOB_MAX_BYTES},
    SourceStore,
};
use crate::wire::*;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, OwnedRwLockReadGuard, OwnedRwLockWriteGuard};

/// Most bundles this process makes at once (each one runs Git processes, so
/// the exports of several sources do not swamp the CPU).
const BUNDLE_EXPORTS_AT_ONCE: usize = 4;

/// The resident's bundle exports: one at a time per source (so two
/// transfers that need the same bundle make it once, the second finding the
/// first one's file), at most [`BUNDLE_EXPORTS_AT_ONCE`] across sources.
/// The sources' slots stay in the map only while someone holds or waits for
/// one.
pub(super) struct BundleExports {
    sources: std::sync::Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>,
    permits: Arc<tokio::sync::Semaphore>,
}

impl BundleExports {
    pub(super) fn new() -> Self {
        Self::with_limit(BUNDLE_EXPORTS_AT_ONCE)
    }

    fn with_limit(limit: usize) -> Self {
        Self {
            sources: std::sync::Mutex::new(BTreeMap::new()),
            permits: Arc::new(tokio::sync::Semaphore::new(limit)),
        }
    }

    fn slot_of(&self, source: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut sources = self.sources.lock().unwrap_or_else(|e| e.into_inner());
        sources.entry(source.to_string()).or_default().clone()
    }

    fn release(&self, source: &str) {
        let mut sources = self.sources.lock().unwrap_or_else(|e| e.into_inner());
        if sources
            .get(source)
            .is_some_and(|slot| Arc::strong_count(slot) == 1)
        {
            sources.remove(source);
        }
    }
}

/// One source's turn to make or remove a bundle, and one of the
/// process's export permits.
struct ExportTurn {
    exports: Arc<BundleExports>,
    source: String,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}
impl Drop for ExportTurn {
    fn drop(&mut self) {
        self.permit = None;
        self.guard = None;
        self.exports.release(&self.source);
    }
}

/// The resident's hold on its transfers (`CapturedInputs::transfer`).
/// Deliveries hold it shared, so the deliveries to several workers run at
/// once; a retry holds it alone, behind the deliveries in front of it. The
/// cross-process `transfer.lock` is taken the same way.
pub(super) enum Local {
    Shared(#[allow(dead_code)] OwnedRwLockReadGuard<()>),
    Exclusive(#[allow(dead_code)] OwnedRwLockWriteGuard<()>),
}

// This lease outlives an interrupted request and every blocking operation it started.
// The file lock also excludes a restarted owner's retry while old IO ends (a
// restarted owner's bundle clean-up waits for the bundles lock).
pub(super) struct Lease {
    _file: LockedTransfer,
    _source: crate::source::retention::Guard,
    measurable: std::sync::atomic::AtomicBool,
    // Set only by what makes this attempt unlike a transfer from nothing (a
    // bundle on top of commits the worker has, an oversized manifest). Unlike
    // `measurable`, an interrupted or resumed upload does not set it.
    skewed: std::sync::atomic::AtomicBool,
    started: u64,
    // Local ownership is the drain barrier: release it after both file locks.
    _local: Local,
}
struct LockedTransfer(File);
impl Drop for LockedTransfer {
    fn drop(&mut self) {
        // A fork/dup can retain the open description after our File is closed.
        // Only the final Arc<Lease> releases this ownership, before local handoff.
        let _ = self.0.unlock();
    }
}
// Retain the existing transfer lease even if cancellation drops the upload
// future while one bounded blocking read is still finishing.
struct OwnedUpload {
    file: crate::source::store::SourceReader,
    _lease: Arc<Lease>,
    read: u64,
    size: u64,
}
impl std::io::Read for OwnedUpload {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let count = std::io::Read::read(&mut self.file, buf)?;
        self.read = self.read.saturating_add(count as u64);
        Ok(count)
    }
}
impl Drop for OwnedUpload {
    fn drop(&mut self) {
        if self.read != self.size {
            self._lease
                .measurable
                .store(false, std::sync::atomic::Ordering::Relaxed);
        }
    }
}
impl std::io::Seek for OwnedUpload {
    fn seek(&mut self, from: std::io::SeekFrom) -> std::io::Result<u64> {
        let offset = std::io::Seek::seek(&mut self.file, from)?;
        if !matches!(from, std::io::SeekFrom::End(0)) && offset != self.read {
            self._lease
                .measurable
                .store(false, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(offset)
    }
}
async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|value| *value).await;
}
fn check_stop(stop: &watch::Receiver<bool>) -> anyhow::Result<()> {
    anyhow::ensure!(!*stop.borrow(), "resident is stopping");
    Ok(())
}

const TIMEOUT: Duration = Duration::from_secs(5);

/// Most files one `blob_put_batch` carries from here. A worker takes 64
/// (`BLOB_BATCH_MAX_OBJECTS`), but stages a batch as part-way files (at
/// most 64 per source), so half of that leaves room for the manifests and
/// the bundle that are staged at the same time.
const BATCH_OBJECTS: usize = 32;
/// Most bytes of content one batch carries from here: 512 KiB is about 700
/// KiB on the wire. Half of what a worker takes (1 MiB), so that a frame
/// (2 MiB) and the inbound bulk budget of a connection (8 MiB, shared with
/// the bundle's chunks) are never close to full.
const BATCH_BYTES: u64 = 512 * 1024;

/// `small` (each at most [`SMALL_BLOB_MAX_BYTES`]) cut into consecutive
/// batches of at most [`BATCH_OBJECTS`] files and [`BATCH_BYTES`] bytes.
fn plan_batches(small: &[BlobWant]) -> Vec<&[BlobWant]> {
    let mut batches = vec![];
    let (mut start, mut bytes) = (0, 0u64);
    for (index, want) in small.iter().enumerate() {
        if index > start && (index - start == BATCH_OBJECTS || bytes + want.size > BATCH_BYTES) {
            batches.push(&small[start..index]);
            (start, bytes) = (index, 0);
        }
        bytes += want.size;
    }
    if start < small.len() {
        batches.push(&small[start..]);
    }
    batches
}

/// One manifest as the wire carries it (compact JSON) is at most what a
/// worker accepts by default (`BlobLimits::default().max_manifest_bytes`,
/// spec chapter 11): a larger one is refused here, before anything of the
/// source is sent.
fn max_manifest_bytes() -> u64 {
    crate::worker::blob_policy::BlobLimits::default().max_manifest_bytes
}

/// Counts and hashes what passes, and refuses the byte that exceeds `limit`.
struct Capped<W> {
    inner: W,
    hasher: sha2::Sha256,
    written: u64,
    limit: u64,
}
impl<W: std::io::Write> std::io::Write for Capped<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.limit - self.written < bytes.len() as u64 {
            return Err(std::io::Error::other(format!(
                "the manifest is larger than {} bytes",
                self.limit
            )));
        }
        let count = self.inner.write(bytes)?;
        sha2::Digest::update(&mut self.hasher, &bytes[..count]);
        self.written += count as u64;
        Ok(count)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// A spooled manifest: an unnamed private file with its digest and size.
struct Spooled {
    file: File,
    digest: Digest,
    size: u64,
}

/// Write `value` as compact JSON to an unnamed temporary file in `dir`,
/// hashing it on the way. The JSON is never held in memory: the serializer
/// writes through one 64 KiB buffer, and the upload reads the file back in
/// chunks of that size. `dir` is the private scratch directory of the source
/// store, on the disk of the state, so the spool is not memory either (the
/// system temporary directory may be). Synchronous IO; callers run it off
/// the executor threads.
fn spool_json<T: serde::Serialize>(
    value: &T,
    dir: &std::path::Path,
    limit: u64,
) -> anyhow::Result<Spooled> {
    use std::io::{Seek, Write};
    let mut out = std::io::BufWriter::with_capacity(
        64 * 1024,
        Capped {
            inner: tempfile::tempfile_in(dir)?,
            hasher: <sha2::Sha256 as sha2::Digest>::new(),
            written: 0,
            limit,
        },
    );
    serde_json::to_writer(&mut out, value)?;
    out.flush()?;
    let Capped {
        inner: mut file,
        hasher,
        written: size,
        ..
    } = out.into_inner().map_err(|e| e.into_error())?;
    let hash: String = sha2::Digest::finalize(hasher)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    file.rewind()?;
    Ok(Spooled {
        file,
        digest: Digest::parse(&format!("sha256:{hash}"))?,
        size,
    })
}

/// Keeps the transfer lease through the last blocking read of a spooled
/// manifest, as [`OwnedUpload`] does for a file of the store.
struct SpooledUpload {
    file: File,
    _lease: Arc<Lease>,
}
impl std::io::Read for SpooledUpload {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        std::io::Read::read(&mut self.file, buf)
    }
}
impl std::io::Seek for SpooledUpload {
    fn seek(&mut self, from: std::io::SeekFrom) -> std::io::Result<u64> {
        std::io::Seek::seek(&mut self.file, from)
    }
}

#[allow(clippy::too_many_arguments)]
async fn put_reader<R: std::io::Read + std::io::Seek + Send + 'static>(
    client: &Client,
    epoch: CoordinatorEpoch,
    source: &SourceId,
    kind: SourceBlobKind,
    reader: R,
    digest: Digest,
    size: u64,
    stop: &mut watch::Receiver<bool>,
) -> anyhow::Result<()> {
    check_stop(stop)?;
    let answer = tokio::select! {
        biased;
        _=stopped(stop)=>anyhow::bail!("resident is stopping"),
        answer=put_blob_reader_as(client,epoch,source,kind,reader,digest,size,0,crate::protocol::chunk::MAX_CHUNK_BYTES,TIMEOUT)=>answer?,
    };
    anyhow::ensure!(answer.complete, "source transfer incomplete");
    Ok(())
}
async fn put_file(
    client: &Client,
    epoch: CoordinatorEpoch,
    source: &SourceId,
    kind: SourceBlobKind,
    upload: UploadFile,
    stop: &mut watch::Receiver<bool>,
    lease: Arc<Lease>,
) -> anyhow::Result<()> {
    let reader = OwnedUpload {
        file: upload.file,
        _lease: lease,
        read: 0,
        size: upload.size,
    };
    put_reader(
        client,
        epoch,
        source,
        kind,
        reader,
        upload.digest,
        upload.size,
        stop,
    )
    .await
}
/// The worker refused a file it was sent (its bytes did not have the digest,
/// say). The file is not hashed before it is sent, so look at it once now: if
/// the local copy is bad, the failure is the one opening it used to give
/// (`source blob digest mismatch`), once, and nothing is sent again; if it is
/// good, the worker's refusal stands. Other failures (stopping, a lost
/// connection) are not about the file and are returned as they are.
async fn recheck_after_refusal(
    store: &SourceStore,
    lease: &Arc<Lease>,
    hash: &str,
    error: anyhow::Error,
) -> anyhow::Error {
    let refused = error
        .downcast_ref::<crate::protocol::transfer::TransferError>()
        .is_some_and(|e| {
            matches!(
                e,
                crate::protocol::transfer::TransferError::Call(crate::protocol::CallError::Remote(
                    _
                ))
            )
        });
    if !refused {
        return error;
    }
    let (read, ownership, name) = (store.clone(), lease.clone(), hash.to_string());
    match tokio::task::spawn_blocking(move || {
        let _ownership = ownership;
        read.open_blob_verified(&name).map(drop)
    })
    .await
    {
        Ok(Err(local)) => local.context(format!("the worker refused source blob {hash}")),
        _ => error,
    }
}
/// The files of a source the worker lacks (`hashes`, with their sizes).
/// Small files go several to a request when the worker agreed on it; the
/// others, and all of them for a worker that did not, one by one.
async fn send_files(
    client: &Client,
    epoch: CoordinatorEpoch,
    store: &SourceStore,
    source: &SourceId,
    hashes: BTreeMap<String, u64>,
    stop: &mut watch::Receiver<bool>,
    lease: &Arc<Lease>,
) -> anyhow::Result<()> {
    let mut single = vec![];
    if client.blob_batch() {
        let mut small = vec![];
        for (hash, size) in hashes {
            if size <= SMALL_BLOB_MAX_BYTES {
                small.push(BlobWant { hash, size });
            } else {
                single.push((hash, size));
            }
        }
        // The next batch is read from the store while the one before is on
        // its way and the worker takes it (the requests themselves go one
        // after the other, each after the answer to the one before).
        let load = |batch: &[BlobWant]| {
            let (read, ownership, wants) = (store.clone(), lease.clone(), batch.to_vec());
            tokio::task::spawn_blocking(move || {
                let _ownership = ownership;
                read.read_small_blobs_verified(&wants)
            })
        };
        let batches = plan_batches(&small);
        let mut next = batches.first().map(|batch| load(batch));
        for index in 0..batches.len() {
            check_stop(stop)?;
            let Some(reading) = next.take() else { break };
            let mut loaded = reading.await??;
            next = batches.get(index + 1).map(|batch| load(batch));
            // (`loaded` holds the store's mutation guard until the answer is
            // in: nothing it carries can be deleted meanwhile)
            let objects = loaded
                .take_blobs()
                .into_iter()
                .map(|b| BlobBatchObject {
                    digest: b.digest,
                    data: Bytes(b.data),
                })
                .collect();
            let answer = tokio::select! {
                biased;
                _=stopped(stop)=>anyhow::bail!("resident is stopping"),
                answer=put_blob_batch(client,epoch,source,objects,TIMEOUT)=>answer?,
            };
            drop(loaded);
            if let Some(refused) = answer.results.iter().find(|r| !r.accepted) {
                anyhow::bail!(
                    "source blob {} refused: {}",
                    refused.digest,
                    refused.reason.as_deref().unwrap_or("no reason given")
                );
            }
            if answer.complete {
                // (whole: the files over the small size are not needed either)
                return Ok(());
            }
        }
    } else {
        single = hashes.into_iter().collect();
    }
    for (hash, size) in single {
        let read = store.clone();
        let ownership = lease.clone();
        let name = hash.clone();
        let upload = tokio::task::spawn_blocking(move || {
            let _ownership = ownership;
            // (the worker checks the digest of what it staged before it keeps
            // it: no separate hashing pass over the file here)
            read.open_blob_for_upload(&name, size)
        })
        .await??;
        check_stop(stop)?;
        if let Err(error) = put_file(
            client,
            epoch,
            source,
            SourceBlobKind::Content,
            upload,
            stop,
            lease.clone(),
        )
        .await
        {
            return Err(recheck_after_refusal(store, lease, &hash, error).await);
        }
    }
    Ok(())
}

pub(super) async fn verify(
    client: &Client,
    source: &SourceId,
    stop: &mut watch::Receiver<bool>,
) -> anyhow::Result<BlobVerifyResponse> {
    verify_blobs(client, source, vec![], stop).await
}

async fn verify_blobs(
    client: &Client,
    source: &SourceId,
    blobs: Vec<BlobRef>,
    stop: &mut watch::Receiver<bool>,
) -> anyhow::Result<BlobVerifyResponse> {
    check_stop(stop)?;
    let call = client.call(
        Request::BlobVerify(BlobVerifyRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            source_id: source.clone(),
            blobs,
        }),
        TIMEOUT,
    );
    let answer = tokio::select! {
        biased;
        _=stopped(stop)=>anyhow::bail!("resident is stopping"),
        answer=call=>answer?,
    };
    match answer {
        Response::BlobVerify(answer) => Ok(answer),
        _ => anyhow::bail!("unexpected source verification answer"),
    }
}
/// Why the frozen plan of a CI run was not delivered to a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PlanFault {
    /// The parent does not have the plan any more, or what it has is not the
    /// plan: no worker can be sent it, the run cannot go on.
    Unrunnable(String),
    /// The worker answered that it does not take it (it holds as many plans
    /// as it may, or as many part-way ones): another worker may.
    Refused(String),
    /// Anything that says nothing about the plan or the worker (the link,
    /// a read that failed): the delivery is tried again.
    Retry(String),
}

/// How a failed transfer of a plan counts: only an answer of the worker
/// itself is a refusal.
pub(super) fn plan_transfer_fault(e: &crate::protocol::transfer::TransferError) -> PlanFault {
    match e {
        crate::protocol::transfer::TransferError::Call(crate::protocol::CallError::Remote(
            answer,
        )) => PlanFault::Refused(format!(
            "frozen plan not taken: {} ({})",
            answer.message, answer.code
        )),
        other => PlanFault::Retry(other.to_string()),
    }
}

/// How a plan the parent could not read counts.
pub(super) fn plan_read_fault(fault: crate::ci::advance::Fault) -> PlanFault {
    match fault {
        crate::ci::advance::Fault::Unrunnable(why) => PlanFault::Unrunnable(why),
        crate::ci::advance::Fault::Transient(why) => PlanFault::Retry(why),
    }
}

/// Deliver the frozen plan of a CI run: the bytes the parent keeps under
/// `digest` in `state`, as a blob of its own kind, 64 KiB at a time. The
/// worker keeps them only when they hash to the digest; one that holds the
/// plan already answers at once (and counts it as delivered now). Only for a
/// connection that negotiated `ci_task_v1`.
pub(super) async fn plan(
    client: &Client,
    epoch: CoordinatorEpoch,
    state: &std::path::Path,
    source: &SourceId,
    digest: &Digest,
) -> Result<(), PlanFault> {
    let (dir, wanted) = (state.to_owned(), digest.clone());
    let bytes = tokio::task::spawn_blocking(move || crate::ci::advance::read_plan(&dir, &wanted))
        .await
        .map_err(|e| PlanFault::Retry(e.to_string()))?
        .map_err(plan_read_fault)?;
    let size = bytes.len() as u64;
    let answer = put_blob_reader_as(
        client,
        epoch,
        source,
        SourceBlobKind::Plan,
        std::io::Cursor::new(bytes),
        digest.clone(),
        size,
        0,
        64 * 1024,
        TIMEOUT,
    )
    .await
    .map_err(|e| plan_transfer_fault(&e))?;
    if !answer.complete {
        return Err(PlanFault::Retry("plan transfer incomplete".into()));
    }
    Ok(())
}

/// Shared by source forwarding and retry. Future source/Vault GC must hold this
/// same cross-process lease; blocking IO retains an Arc until it has drained.
/// `transfer.lock` is taken shared or alone as `ownership` is.
pub(super) async fn lease(
    store: &SourceStore,
    stop: &mut watch::Receiver<bool>,
    ownership: Local,
) -> anyhow::Result<Arc<Lease>> {
    check_stop(stop)?;
    let source = store.mutation_guard()?;
    lease_guarded(store, stop, ownership, source).await
}

/// Foreground retry input ownership. Blocking Source SH acquisition happens
/// outside admission/the coordinator actor and never on an async runtime worker.
/// The local slot is kept while the source lock is waited for again after it
/// was busy (a collection or a capture holds it for a moment), so the caller
/// keeps its place in line. Acquisition ends on stop, or when this call is
/// dropped; a detached acquisition keeps local ownership until it drains.
pub(super) async fn foreground_lease(
    store: &SourceStore,
    stop: &mut watch::Receiver<bool>,
    ownership: Local,
) -> anyhow::Result<Arc<Lease>> {
    check_stop(stop)?;
    let sources = store.clone();
    let given_up = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let _dropped = GivenUp(given_up.clone());
    let halted = stop.clone();
    let acquisition = tokio::task::spawn_blocking(move || loop {
        match sources.foreground_guard() {
            Ok(source) => return Ok((source, ownership)),
            Err(error)
                if error.is::<crate::source::retention::ForegroundBusy>()
                    && !given_up.load(std::sync::atomic::Ordering::SeqCst)
                    && !*halted.borrow() => {}
            Err(error) => return Err(error),
        }
    });
    let (source, ownership) = tokio::select! {
        biased;
        _=stopped(stop)=>anyhow::bail!("resident is stopping"),
        result=acquisition=>result??,
    };
    lease_guarded(store, stop, ownership, source).await
}

/// Says to a detached acquisition that nobody waits for it any more.
struct GivenUp(Arc<std::sync::atomic::AtomicBool>);
impl Drop for GivenUp {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

async fn lease_guarded(
    store: &SourceStore,
    stop: &mut watch::Receiver<bool>,
    ownership: Local,
    source: crate::source::retention::Guard,
) -> anyhow::Result<Arc<Lease>> {
    let shared = matches!(ownership, Local::Shared(_));
    // Preserve source-before-local teardown on error/cancellation while waiting
    // for transfer.lock too; tuple fields drop in declaration order.
    let input = (source, ownership);
    check_stop(stop)?;
    let path = store.root().join("transfer.lock");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    anyhow::ensure!(
        meta.is_file()
            && meta.nlink() == 1
            && meta.uid() == rustix::process::geteuid().as_raw()
            && meta.mode() & 0o077 == 0,
        "unsafe source transfer lock"
    );
    loop {
        check_stop(stop)?;
        let taken = if shared {
            file.try_lock_shared()
        } else {
            file.try_lock()
        };
        match taken {
            Ok(()) => break,
            Err(TryLockError::WouldBlock) => {
                tokio::select! {biased; _=stopped(stop)=>anyhow::bail!("resident is stopping"), _=tokio::time::sleep(Duration::from_millis(25))=>{}}
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(Arc::new(Lease {
        _local: input.1,
        _file: LockedTransfer(file),
        _source: input.0,
        measurable: std::sync::atomic::AtomicBool::new(true),
        skewed: std::sync::atomic::AtomicBool::new(false),
        started: crate::platform::monotonic_ms(),
    }))
}

/// What one delivery attempt tells the transfer measurement.
pub(super) struct Attempt {
    /// Phase origin: after both local and file ownership leases. `None` when
    /// the leases were not obtained.
    pub started: Option<u64>,
    /// The attempt alone is a representative transfer from nothing.
    pub measurable: bool,
    /// The attempt is unlike a transfer from nothing even when it continues one.
    pub skewed: bool,
    /// How long each step of the attempt took (the steps it reached).
    pub phases: PhaseTimes,
    pub outcome: anyhow::Result<()>,
}

/// Milliseconds one delivery attempt spent in each of its steps: reading
/// the source's manifests here, sending them, asking which files the worker
/// holds, sending the files it lacks (the worker publishes the source in the
/// answer to the last of them), and exporting and sending the bundle.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub(super) struct PhaseTimes {
    pub read_ms: u64,
    pub manifests_ms: u64,
    pub present_ms: u64,
    pub files_ms: u64,
    pub bundle_ms: u64,
}

/// One attempt to deliver the source, timed from after both ownership leases.
/// `unready`: the caller has just asked the worker, which answered that the
/// source is not ready; the attempt does not ask that again.
#[allow(clippy::too_many_arguments)]
pub(super) async fn source_timed(
    client: &Client,
    epoch: CoordinatorEpoch,
    store: SourceStore,
    source: &SourceId,
    env: BTreeMap<String, String>,
    mut stop: watch::Receiver<bool>,
    ownership: Local,
    exports: Arc<BundleExports>,
    unready: bool,
) -> Attempt {
    let lease = match lease(&store, &mut stop, ownership).await {
        Ok(lease) => lease,
        Err(error) => {
            return Attempt {
                started: None,
                measurable: false,
                skewed: false,
                phases: PhaseTimes::default(),
                outcome: Err(error),
            }
        }
    };
    let started = lease.started;
    let mut phases = PhaseTimes::default();
    let outcome = source_inner(
        client,
        epoch,
        &store,
        source,
        env,
        &mut stop,
        &lease,
        &mut phases,
        unready,
        &exports,
    )
    .await;
    // The bundles are kept for the next transfer that needs one of them, a
    // bounded time and number (`SourceStore::sweep_bundles`). What is past
    // that goes now, when no export holds the bundles (an export sweeps them
    // itself); this attempt does not wait for one.
    let (clean, retained) = (store.clone(), lease.clone());
    let swept = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let _lease = retained;
        if let Some(held) = clean.try_lock_bundles()? {
            clean.sweep_bundles(
                std::path::Path::new(""),
                std::time::SystemTime::now(),
                &held,
            )?;
        }
        Ok(())
    })
    .await;
    if let Ok(Err(error)) = swept {
        eprintln!("cannot remove the old source bundles: {error:#}");
    }
    let relaxed = std::sync::atomic::Ordering::Relaxed;
    Attempt {
        started: Some(started),
        measurable: lease.measurable.load(relaxed),
        skewed: lease.skewed.load(relaxed),
        phases,
        outcome,
    }
}

/// Run `f` on a blocking thread with the bundle files of `source` to
/// itself and the others shared: the source's slot in `exports` (one
/// transfer at a time per source, so two that need the same bundle make it
/// once, the second finding the first one's file), one of the process's
/// export permits (the exports of different sources run at once, a few at
/// a time), and the store's bundles lock held shared (any number of
/// holders, in this process and in a restarted resident's draining one; a
/// sweep needs it alone and is skipped when it cannot have it). Waits for
/// all until `stop`. A call that is dropped leaves `f` to finish under
/// `lease`, holding all.
async fn with_bundles<T: Send + 'static>(
    store: &SourceStore,
    exports: &Arc<BundleExports>,
    source: &str,
    stop: &mut watch::Receiver<bool>,
    lease: &Arc<Lease>,
    f: impl FnOnce(&SourceStore, crate::source::store::BundlesShared) -> anyhow::Result<T>
        + Send
        + 'static,
) -> anyhow::Result<T> {
    check_stop(stop)?;
    let slot = exports.slot_of(source);
    // Made before the wait: whichever way the call ends, a stop or a drop
    // while it waits for the slot too, the turn gives the source's entry back.
    let mut turn = ExportTurn {
        exports: exports.clone(),
        source: source.to_string(),
        guard: None,
        permit: None,
    };
    tokio::select! {
        biased;
        _=stopped(stop)=>anyhow::bail!("resident is stopping"),
        guard=slot.lock_owned()=>turn.guard = Some(guard),
    }
    tokio::select! {
        biased;
        _=stopped(stop)=>anyhow::bail!("resident is stopping"),
        permit=exports.permits.clone().acquire_owned()=>turn.permit = Some(permit?),
    }
    let held = loop {
        check_stop(stop)?;
        let read = store.clone();
        match tokio::task::spawn_blocking(move || read.try_lock_bundles_shared()).await?? {
            Some(held) => break held,
            None => {
                tokio::select! {biased; _=stopped(stop)=>anyhow::bail!("resident is stopping"), _=tokio::time::sleep(Duration::from_millis(25))=>{}}
            }
        }
    };
    let (read, ownership) = (store.clone(), lease.clone());
    tokio::task::spawn_blocking(move || {
        let _ownership = ownership;
        let _turn = turn;
        f(&read, held)
    })
    .await?
}
/// The files one `blob_verify` asks about of a worker that did not agree on
/// `blob_batch` (and looks up each file on its own).
const VERIFY_DIGESTS_ONE_BY_ONE: usize = 256;

/// The bundles one transfer of a source builds at most: the first, and the
/// rebuilds after the worker answered `bundle_base_missing`.
const BUNDLE_ATTEMPTS: usize = 3;

/// The commits the bundle of `attempt` (0 for the first) is built on, given
/// the ones the worker names now (`reported`) and the ones it named for the
/// attempt before (`previous`).
///
/// What the worker names only makes the bundle smaller. A worker that refused
/// a bundle and names the same commits again would refuse the same bundle
/// again, and on the last attempt nothing is left to try after it: then the
/// bundle carries the whole history of the execution commit (no commits),
/// which needs nothing from the worker's clone.
fn bundle_basis(
    attempt: usize,
    previous: Option<&std::collections::BTreeSet<String>>,
    reported: &[String],
) -> Vec<String> {
    let repeated = previous.is_some_and(|p| {
        reported
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            == *p
    });
    if repeated || attempt + 1 == BUNDLE_ATTEMPTS {
        return vec![];
    }
    reported.to_vec()
}

#[allow(clippy::too_many_arguments)]
async fn source_inner(
    client: &Client,
    epoch: CoordinatorEpoch,
    store: &SourceStore,
    source: &SourceId,
    env: BTreeMap<String, String>,
    stop: &mut watch::Receiver<bool>,
    lease: &Arc<Lease>,
    phases: &mut PhaseTimes,
    unready: bool,
    exports: &Arc<BundleExports>,
) -> anyhow::Result<()> {
    let ms = |t: std::time::Instant| t.elapsed().as_millis() as u64;
    let step = std::time::Instant::now();
    let id = crate::source::classify::ci_id_of(source)
        .ok_or_else(|| anyhow::anyhow!("invalid captured source"))?;
    let read = store.clone();
    let ownership = lease.clone();
    let (manifest, closure) = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let _ownership = ownership;
        let manifest = read
            .manifest(&id)?
            .ok_or_else(|| anyhow::anyhow!("input source unavailable"))?;
        let closure = read.closure(&manifest)?;
        Ok((manifest, closure))
    })
    .await??;
    phases.read_ms = ms(step);
    check_stop(stop)?;
    let step = std::time::Instant::now();
    // The caller that asked the worker a moment ago, and heard that the
    // source is not ready, is not asked again (nothing else sends this
    // worker this source meanwhile).
    if !unready && verify(client, source, stop).await?.ready {
        lease
            .measurable
            .store(false, std::sync::atomic::Ordering::Relaxed);
        return Ok(());
    }
    // The wire requires the root manifest first; remaining manifests are its closure.
    // Secrets are metadata only.
    // The JSON of a manifest goes through a spool file, 64 KiB at a time.
    let closure = Arc::new(closure);
    for index in (0..closure.len()).rev() {
        let (items, ownership) = (closure.clone(), lease.clone());
        let scratch = store.root().join("tmp");
        let spooled = tokio::task::spawn_blocking(move || {
            let _ownership = ownership;
            spool_json(&items[index], &scratch, max_manifest_bytes())
        })
        .await??;
        check_stop(stop)?;
        if spooled.size > 64 * 1024 {
            lease
                .measurable
                .store(false, std::sync::atomic::Ordering::Relaxed);
            lease
                .skewed
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let reader = SpooledUpload {
            file: spooled.file,
            _lease: lease.clone(),
        };
        put_reader(
            client,
            epoch,
            source,
            SourceBlobKind::Manifest,
            reader,
            spooled.digest,
            spooled.size,
            stop,
        )
        .await?;
    }
    phases.manifests_ms = ms(step);
    let step = std::time::Instant::now();
    let mut hashes = BTreeMap::new();
    for item in closure.iter() {
        for entry in &item.object_manifest.entries {
            if let Some(size) = hashes.insert(entry.hash.clone(), entry.size) {
                anyhow::ensure!(size == entry.size, "source blob has conflicting sizes");
            }
        }
    }
    // A retry can find most of a large workspace already on the worker.
    // Query in batches of as many as the worker takes in one question (every
    // version of the worker has taken this many): each question also makes
    // the worker look at its clone, so fewer questions cost it less. A worker
    // that did not agree on `blob_batch` looks up each file on its own (a lock
    // and a connection each), so 4096 of them may not be answered within the
    // timeout: it is asked 256 at a time, as before.
    let blobs = hashes
        .iter()
        .map(|(hash, size)| {
            Ok(BlobRef {
                kind: SourceBlobKind::Content,
                digest: Digest::parse(&format!("sha256:{hash}"))?,
                total_size: *size,
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let per_question = if client.blob_batch() {
        crate::worker::policy::MAX_VERIFY_DIGESTS
    } else {
        VERIFY_DIGESTS_ONE_BY_ONE
    };
    for batch in blobs.chunks(per_question) {
        let verified = verify_blobs(client, source, batch.to_vec(), stop).await?;
        if verified.ready {
            return Ok(());
        }
        for digest in verified.present {
            if let Some(hash) = digest.as_str().strip_prefix("sha256:") {
                hashes.remove(hash);
            }
        }
    }
    phases.present_ms = ms(step);
    let step = std::time::Instant::now();
    send_files(client, epoch, store, source, hashes, stop, lease).await?;
    phases.files_ms = ms(step);
    let step = std::time::Instant::now();
    // At most the original bundle and two bounded base rebuilds; the last
    // one, or one the worker asks on the same commits again, carries the
    // whole history (see `bundle_basis`).
    let outcome = async {
        let mut previous = None;
        for attempt in 0..BUNDLE_ATTEMPTS {
            let response = verify(client, source, stop).await?;
            if response.ready {
                return Ok(());
            }
            anyhow::ensure!(
                response.bundle_needed,
                "source verification did not request a bundle"
            );
            let reported = response
                .have
                .into_iter()
                .flat_map(|h| h.commits)
                .collect::<Vec<_>>();
            if !reported.is_empty() {
                lease
                    .measurable
                    .store(false, std::sync::atomic::Ordering::Relaxed);
                lease
                    .skewed
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
            let have = bundle_basis(attempt, previous.as_ref(), &reported);
            previous = Some(
                reported
                    .into_iter()
                    .collect::<std::collections::BTreeSet<_>>(),
            );
            let bundle_source = manifest.source_id.clone();
            let manifest = manifest.clone();
            let env = env.clone();
            let cancellation = stop.clone();
            // The bundle another transfer of this source made on the same
            // commits (to another worker, or an attempt that was cut) is
            // sent again rather than made again; two that need one at once
            // make it once (see `with_bundles`).
            let (path, upload) = with_bundles(
                store,
                exports,
                &bundle_source,
                stop,
                lease,
                move |read, held| {
                    let (path, upload, _reused) = read.bundle_for_upload(
                        &local_ci::ExecContext::new(env),
                        &manifest,
                        &have,
                        held,
                    )?;
                    // Runtime teardown may drop the async job while this export
                    // is still running; the bundle stays for the next transfer.
                    if *cancellation.borrow() {
                        anyhow::bail!("resident is stopping");
                    }
                    Ok((path, upload))
                },
            )
            .await?;
            match put_file(
                client,
                epoch,
                source,
                SourceBlobKind::Bundle,
                upload,
                stop,
                lease.clone(),
            )
            .await
            {
                Ok(()) => {}
                Err(error) => {
                    // The worker refused the bundle (it does not unpack, or
                    // it is built on commits the worker lacks): it is not
                    // sent again, the next one is made anew. Any other
                    // answer (a busy worker, a link that broke) says nothing
                    // of the bundle, which stays (for `BUNDLE_REUSE` since it
                    // was made, at most).
                    let answered = error
                        .downcast_ref::<crate::protocol::transfer::TransferError>()
                        .and_then(|e| match e {
                            crate::protocol::transfer::TransferError::Call(
                                crate::protocol::CallError::Remote(api),
                            ) => Some(api),
                            _ => None,
                        });
                    let base_missing = answered.is_some_and(|api| {
                        matches!(
                            api.conflict_reason,
                            Some(crate::error::ConflictReason::BundleBaseMissing { .. })
                        )
                    });
                    let refused = base_missing
                        || answered
                            .is_some_and(|api| api.code == crate::error::ErrorCode::InvalidInput);
                    if refused {
                        let forgotten = with_bundles(
                            store,
                            exports,
                            &bundle_source,
                            stop,
                            lease,
                            move |read, held| read.forget_bundle(&path, &held),
                        )
                        .await;
                        // (one that does not go is said; the worker's answer
                        // is what this attempt ends with)
                        if let Err(e) = forgotten {
                            eprintln!("cannot remove the refused source bundle: {e:#}");
                        }
                        if base_missing {
                            continue;
                        }
                    }
                    return Err(error);
                }
            }
        }
        anyhow::ensure!(
            verify(client, source, stop).await?.ready,
            "source bundle rebuild limit reached"
        );
        Ok(())
    }
    .await;
    phases.bundle_ms = ms(step);
    outcome
}

#[cfg(test)]
mod bundle_basis_tests {
    use super::*;
    use std::collections::BTreeSet;

    fn commits(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.repeat(40)).collect()
    }

    #[test]
    fn the_first_bundle_is_built_on_what_the_worker_names() {
        assert_eq!(bundle_basis(0, None, &commits(&["a"])), commits(&["a"]));
    }

    #[test]
    fn a_rebuild_on_other_commits_is_built_on_them() {
        let previous = BTreeSet::from_iter(commits(&["a"]));
        assert_eq!(
            bundle_basis(1, Some(&previous), &commits(&["b"])),
            commits(&["b"])
        );
    }

    #[test]
    fn a_rebuild_on_the_same_commits_carries_the_whole_history() {
        let previous = BTreeSet::from_iter(commits(&["a", "b"]));
        assert!(bundle_basis(1, Some(&previous), &commits(&["b", "a", "b"])).is_empty());
    }

    #[test]
    fn the_last_rebuild_carries_the_whole_history() {
        let previous = BTreeSet::from_iter(commits(&["a"]));
        let last = BUNDLE_ATTEMPTS - 1;
        assert!(bundle_basis(last, Some(&previous), &commits(&["b"])).is_empty());
    }
}

#[cfg(test)]
mod measured_tests {
    use super::*;
    use std::io::{Read, Seek, SeekFrom};
    async fn upload() -> (tempfile::TempDir, Arc<Lease>, OwnedUpload) {
        let dir = crate::test_tmp::tempdir().unwrap();
        let source = SourceStore::open(dir.path()).unwrap();
        let local = Local::Exclusive(Arc::new(tokio::sync::RwLock::new(())).write_owned().await);
        let lease = Arc::new(Lease {
            _local: local,
            _file: LockedTransfer(tempfile::tempfile().unwrap()),
            _source: source.mutation_guard().unwrap(),
            measurable: std::sync::atomic::AtomicBool::new(true),
            skewed: std::sync::atomic::AtomicBool::new(false),
            started: crate::platform::monotonic_ms(),
        });
        let (hash, _) = {
            let bytes: &[u8] = b"abcdefgh";
            let hash = format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(bytes));
            let want = crate::source::diff::BlobWant {
                hash: hash.clone(),
                size: 8,
            };
            source.ingest_blob(&want, &mut &bytes[..]).unwrap();
            (hash, 8u64)
        };
        let file = source.open_blob_verified(&hash).unwrap().file;
        let reader = OwnedUpload {
            file,
            _lease: lease.clone(),
            read: 0,
            size: 8,
        };
        (dir, lease, reader)
    }
    #[tokio::test]
    async fn contiguous_chunks_with_size_probes_are_complete_but_resume_is_unknown() {
        let (_dir, lease, mut reader) = upload().await;
        let mut bytes = [0; 4];
        assert_eq!(reader.seek(SeekFrom::End(0)).unwrap(), 8);
        reader.seek(SeekFrom::Start(0)).unwrap();
        reader.read_exact(&mut bytes).unwrap();
        reader.seek(SeekFrom::End(0)).unwrap();
        reader.seek(SeekFrom::Start(4)).unwrap();
        reader.read_exact(&mut bytes).unwrap();
        drop(reader);
        assert!(lease.measurable.load(std::sync::atomic::Ordering::Relaxed));
        let (_dir, lease, mut reader) = upload().await;
        reader.seek(SeekFrom::Start(4)).unwrap();
        reader.read_exact(&mut bytes).unwrap();
        drop(reader);
        assert!(!lease.measurable.load(std::sync::atomic::Ordering::Relaxed));
        let (_dir, lease, mut reader) = upload().await;
        reader.seek(SeekFrom::Start(0)).unwrap();
        reader.read_exact(&mut bytes).unwrap();
        drop(reader);
        assert!(!lease.measurable.load(std::sync::atomic::Ordering::Relaxed));
    }
}

#[cfg(test)]
mod measured_lease_tests {
    use super::*;
    #[tokio::test]
    async fn final_lease_drop_releases_inherited_transfer_description_before_local_handoff() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = SourceStore::open(dir.path()).unwrap();
        let local = Arc::new(tokio::sync::RwLock::new(()));
        let (_stop, mut stopping) = watch::channel(false);
        let owner = lease(
            &store,
            &mut stopping,
            Local::Exclusive(local.clone().write_owned().await),
        )
        .await
        .unwrap();
        let inherited = owner._file.0.try_clone().unwrap();
        let independent = OpenOptions::new()
            .read(true)
            .write(true)
            .open(store.root().join("transfer.lock"))
            .unwrap();
        let retained = owner.clone();
        drop(owner);
        assert!(matches!(
            independent.try_lock(),
            Err(TryLockError::WouldBlock)
        ));
        assert!(store.retention.guard(true).is_err());
        assert!(local.try_write().is_err());
        drop(retained);
        let _next = local.write_owned().await;
        independent.try_lock().unwrap();
        let _exclusive = store.retention.guard(true).unwrap();
        drop(inherited);
        assert!(matches!(
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(store.root().join("transfer.lock"))
                .unwrap()
                .try_lock(),
            Err(TryLockError::WouldBlock)
        ));
    }

    /// Deliveries hold the transfer shared, together; a retry holds it
    /// alone, so it waits for every delivery in front of it, in the resident
    /// and across processes (`transfer.lock`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deliveries_share_the_transfer_and_a_retry_waits_for_them_all() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = SourceStore::open(dir.path()).unwrap();
        let local = Arc::new(tokio::sync::RwLock::new(()));
        let (_stop, mut stopping) = watch::channel(false);
        let shared = || Local::Shared(local.clone().try_read_owned().unwrap());
        let one = lease(&store, &mut stopping, shared()).await.unwrap();
        let two = tokio::time::timeout(
            Duration::from_secs(1),
            lease(&store, &mut stopping, shared()),
        )
        .await
        .expect("a second delivery does not wait for the first")
        .unwrap();
        // another process that wants it alone waits for both
        let other = OpenOptions::new()
            .read(true)
            .write(true)
            .open(store.root().join("transfer.lock"))
            .unwrap();
        assert!(matches!(other.try_lock(), Err(TryLockError::WouldBlock)));
        other.try_lock_shared().unwrap();
        other.unlock().unwrap();
        let (sources, waiting) = (store.clone(), local.clone());
        let retry = tokio::spawn(async move {
            let (_stop, mut stopping) = watch::channel(false);
            let alone = Local::Exclusive(waiting.write_owned().await);
            lease(&sources, &mut stopping, alone).await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!retry.is_finished());
        drop(one);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!retry.is_finished());
        drop(two);
        let alone = tokio::time::timeout(Duration::from_secs(2), retry)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            other.try_lock_shared(),
            Err(TryLockError::WouldBlock)
        ));
        drop(alone);
        other.try_lock().unwrap();
    }

    #[tokio::test]
    async fn phase_origin_excludes_local_and_file_ownership_waits() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = SourceStore::open(dir.path()).unwrap();
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(store.root().join("transfer.lock"))
            .unwrap();
        lock.try_lock().unwrap();
        let local = Arc::new(tokio::sync::RwLock::new(()));
        let blocked = local.clone().write_owned().await;
        let (_keep_alive, mut stop) = watch::channel(false);
        let before = crate::platform::monotonic_ms();
        let mut job = tokio::spawn(async move {
            let ownership = Local::Exclusive(local.write_owned().await);
            lease(&store, &mut stop, ownership).await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!job.is_finished());
        drop(blocked);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!job.is_finished());
        let released = crate::platform::monotonic_ms();
        lock.unlock().unwrap();
        let acquired = tokio::time::timeout(Duration::from_secs(1), &mut job)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(acquired.started >= released);
        assert!(acquired.started.saturating_sub(before) >= 50);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn foreground_source_wait_stop_and_cancellation_keep_local_ownership_until_drain() {
        for cancel in [false, true] {
            let dir = crate::test_tmp::tempdir().unwrap();
            let store = SourceStore::open(dir.path()).unwrap();
            let exclusive = store.retention.guard(true).unwrap();
            let local = Arc::new(tokio::sync::RwLock::new(()));
            let ownership = Local::Exclusive(local.clone().write_owned().await);
            let (stop, mut stopping) = watch::channel(false);
            let sources = store.clone();
            let pending =
                tokio::spawn(
                    async move { foreground_lease(&sources, &mut stopping, ownership).await },
                );
            tokio::time::timeout(Duration::from_secs(1), async {
                while store.foreground_wait_count() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            if cancel {
                pending.abort();
                assert!(matches!(pending.await, Err(error) if error.is_cancelled()));
            } else {
                stop.send(true).unwrap();
                assert!(tokio::time::timeout(Duration::from_secs(1), pending)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_err());
            }
            // Async cancellation is not cancellation of the owned blocking IO.
            assert!(local.try_write().is_err());
            drop(exclusive);
            let _drained = tokio::time::timeout(Duration::from_secs(2), local.write_owned())
                .await
                .unwrap();
            let _exclusive = store.retention.guard(true).unwrap();
        }
    }

    #[tokio::test]
    async fn foreground_transfer_wait_stop_releases_source_before_local_handoff() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = SourceStore::open(dir.path()).unwrap();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(store.root().join("transfer.lock"))
            .unwrap();
        file.try_lock().unwrap();
        let local = Arc::new(tokio::sync::RwLock::new(()));
        let ownership = Local::Exclusive(local.clone().write_owned().await);
        let (stop, mut stopping) = watch::channel(false);
        let sources = store.clone();
        let pending =
            tokio::spawn(async move { foreground_lease(&sources, &mut stopping, ownership).await });
        // Wait until the blocked foreground task holds the source guard. Probe
        // with a bare try-lock on its own descriptor, released at once: the
        // real exclusive guard syncs the file and its directory, and a loop of
        // those held the lock nearly all the time on a slow disk, so the
        // waiter's periodic shared attempt never got in before the timeout.
        let probe = OpenOptions::new()
            .read(true)
            .write(true)
            .open(store.root().join("mutation.lock"))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                match probe.try_lock() {
                    Ok(()) => probe.unlock().unwrap(),
                    Err(TryLockError::WouldBlock) => break,
                    Err(TryLockError::Error(error)) => panic!("{error}"),
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap();
        drop(probe);
        stop.send(true).unwrap();
        assert!(pending.await.unwrap().is_err());
        let _next = local.write_owned().await;
        let _exclusive = store.retention.guard(true).unwrap();
        // Stopping the waiter must not unlock the separate transfer owner.
        assert!(matches!(
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(store.root().join("transfer.lock"))
                .unwrap()
                .try_lock(),
            Err(TryLockError::WouldBlock)
        ));
    }

    #[tokio::test]
    async fn cancelled_ownership_wait_has_no_measurement_origin() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = SourceStore::open(dir.path()).unwrap();
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(store.root().join("transfer.lock"))
            .unwrap();
        lock.try_lock().unwrap();
        let ownership =
            Local::Exclusive(Arc::new(tokio::sync::RwLock::new(())).write_owned().await);
        let (cancel, mut stop) = watch::channel(false);
        let job = tokio::spawn(async move { lease(&store, &mut stop, ownership).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!job.is_finished());
        cancel.send(true).unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(1), job)
            .await
            .unwrap()
            .unwrap()
            .is_err());
    }
}

#[cfg(test)]
mod spool_tests {
    use super::*;
    use std::io::Read;

    fn value(len: usize) -> serde_json::Value {
        serde_json::json!({"entries": vec!["0123456789abcdef"; len]})
    }

    #[test]
    fn the_spool_holds_the_compact_json_with_its_digest_and_size() {
        // Larger than the 64 KiB buffer, so it reaches the file in pieces.
        let v = value(20_000);
        let want = serde_json::to_vec(&v).unwrap();
        assert!(want.len() > 3 * 64 * 1024);
        let dir = crate::test_tmp::tempdir().unwrap();
        let mut spooled = spool_json(&v, dir.path(), want.len() as u64).unwrap();
        assert_eq!(spooled.size, want.len() as u64);
        assert_eq!(spooled.digest, Digest::of_bytes(&want));
        // It is rewound: the upload reads it from the start.
        let mut got = Vec::new();
        spooled.file.read_to_end(&mut got).unwrap();
        assert_eq!(got, want);
        // It has no name: nothing is left to clean up, whatever happens.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        // Without the directory there is no spool (it is not made elsewhere).
        assert!(spool_json(&v, &dir.path().join("absent"), u64::MAX).is_err());
    }

    #[test]
    fn a_manifest_one_byte_over_the_limit_is_refused() {
        let dir = crate::test_tmp::tempdir().unwrap();
        for len in [1, 20_000] {
            let v = value(len);
            let size = serde_json::to_vec(&v).unwrap().len() as u64;
            assert_eq!(spool_json(&v, dir.path(), size).unwrap().size, size);
            let error = spool_json(&v, dir.path(), size - 1).err().unwrap();
            assert!(
                format!("{error:#}").contains(&format!("larger than {} bytes", size - 1)),
                "{error:#}"
            );
        }
        assert_eq!(max_manifest_bytes(), 67_108_864);
    }

    #[test]
    fn the_cap_counts_what_was_written_across_calls() {
        use std::io::Write;
        let mut out = Capped {
            inner: Vec::new(),
            hasher: <sha2::Sha256 as sha2::Digest>::new(),
            written: 0,
            limit: 5,
        };
        assert_eq!(out.write(b"abc").unwrap(), 3);
        assert!(out.write(b"def").is_err());
        assert_eq!(out.write(b"de").unwrap(), 2);
        assert!(out.write(b"f").is_err());
        assert_eq!((out.written, out.inner.as_slice()), (5, &b"abcde"[..]));
    }
}

#[cfg(test)]
mod batch_tests {
    use super::*;
    use crate::group::{self, Keys};
    use crate::ids::{AgentEpoch, WorkerBootId, WorkerId};
    use crate::protocol::hello::WorkerIdentity;
    use crate::protocol::{accept, connect, ClientConfig, Membership, ServerConfig};
    use std::sync::Mutex;

    fn wants(sizes: &[u64]) -> Vec<BlobWant> {
        sizes
            .iter()
            .enumerate()
            .map(|(i, size)| BlobWant {
                hash: format!("{i:064x}"),
                size: *size,
            })
            .collect()
    }
    fn shape(batches: Vec<&[BlobWant]>) -> Vec<Vec<u64>> {
        batches
            .into_iter()
            .map(|b| b.iter().map(|w| w.size).collect())
            .collect()
    }

    #[test]
    fn batches_hold_at_most_32_files_and_512_kib_and_keep_the_order() {
        assert!(plan_batches(&[]).is_empty());
        // 100 small files: 32 + 32 + 32 + 4.
        let many = wants(&[1000; 100]);
        let planned = plan_batches(&many);
        assert_eq!(
            planned.iter().map(|b| b.len()).collect::<Vec<_>>(),
            [32, 32, 32, 4]
        );
        let flat: Vec<&BlobWant> = planned.iter().flat_map(|b| b.iter()).collect();
        assert_eq!(flat, many.iter().collect::<Vec<_>>());
        // 100 KiB files: 5 fit in 512 KiB, the sixth starts the next batch.
        let kib = 1024;
        assert_eq!(
            shape(plan_batches(&wants(&[100 * kib; 11]))),
            [vec![100 * kib; 5], vec![100 * kib; 5], vec![100 * kib]]
        );
        // A file that does not fit with the one before it starts a batch.
        assert_eq!(
            shape(plan_batches(&wants(&[300 * kib, 300 * kib, 10]))),
            [vec![300 * kib], vec![300 * kib, 10]]
        );
        for sizes in [vec![128 * kib; 9], vec![1, 400 * kib, 112 * kib, 5, 5]] {
            for batch in plan_batches(&wants(&sizes)) {
                assert!(batch.len() <= BATCH_OBJECTS);
                assert!(batch.iter().map(|w| w.size).sum::<u64>() <= BATCH_BYTES);
            }
        }
    }

    /// What the fake worker was asked.
    #[derive(Default)]
    struct Seen {
        /// The sizes of the objects of each `blob_put_batch`.
        batches: Vec<Vec<usize>>,
        /// The `blob_put`s of single files.
        singles: usize,
    }

    /// A worker that takes everything, except what `refuse` names (a
    /// position in the order the objects arrive), and says the source is
    /// complete after `complete_after` batches.
    async fn deliver(
        small: usize,
        small_size: usize,
        large: usize,
        agreed: bool,
        refuse: Option<usize>,
        complete_after: Option<usize>,
    ) -> (anyhow::Result<()>, Seen) {
        deliver_with(
            small,
            small_size,
            large,
            agreed,
            refuse,
            complete_after,
            Worker::Takes,
        )
        .await
    }
    #[derive(Clone, Copy, PartialEq)]
    enum Worker {
        Takes,
        /// The files over the small size are corrupted on disk and the worker
        /// checks each digest as the real one does.
        Checks,
        /// The files are good and the worker refuses them anyway.
        Refuses,
    }
    /// As [`deliver`]; with `corrupt` the files over the small size are
    /// changed on disk (same size) after they were stored, and the worker
    /// checks the digest of each single file as the real one does.
    async fn deliver_with(
        small: usize,
        small_size: usize,
        large: usize,
        agreed: bool,
        refuse: Option<usize>,
        complete_after: Option<usize>,
        worker: Worker,
    ) -> (anyhow::Result<()>, Seen) {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = SourceStore::open(&dir.path().join("coordinator")).unwrap();
        let mut hashes = BTreeMap::new();
        let mut sizes = vec![small_size; small];
        sizes.extend(vec![SMALL_BLOB_MAX_BYTES as usize + 1; large]);
        for (i, size) in sizes.iter().enumerate() {
            let bytes = format!("file number {i}\n").repeat(size / 8 + 1)[..*size].to_string();
            let hash = format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(&bytes));
            let want = BlobWant {
                hash: hash.clone(),
                size: *size as u64,
            };
            store.ingest_blob(&want, &mut bytes.as_bytes()).unwrap();
            if worker == Worker::Checks && *size > SMALL_BLOB_MAX_BYTES as usize {
                let path = store.object_store().unwrap().object_path(&hash);
                std::fs::write(&path, vec![b'x'; *size]).unwrap();
            }
            hashes.insert(hash, *size as u64);
        }
        let cluster = crate::ids::ClusterId::generate();
        let me = crate::ids::CoordinatorId::generate();
        let (ours, theirs) = crate::protocol::transport::duplex_pair(64 * 1024);
        let server = ServerConfig::new(
            cluster.clone(),
            WorkerIdentity {
                capabilities: None,
                worker_id: WorkerId::parse("w1").unwrap(),
                worker_boot_id: WorkerBootId::parse("boot-1").unwrap(),
                agent_epoch: AgentEpoch(1),
                profile: "p".into(),
                profile_fingerprint: Digest::of_bytes(b"p"),
                coordinator_epoch: CoordinatorEpoch(1),
            },
            Keys::only(group::test_key()),
        );
        let seen = Arc::new(Mutex::new(Seen::default()));
        let log = seen.clone();
        let peer = tokio::spawn(async move {
            let mut accepted = accept(theirs, server).await.unwrap();
            let mut arrived = 0usize;
            let mut staged: Vec<u8> = vec![];
            while let Some(inbound) = accepted.incoming.next().await {
                let answer = match &inbound.request {
                    Request::BlobPutBatch(r) => {
                        let mut seen = log.lock().unwrap();
                        seen.batches
                            .push(r.objects.iter().map(|o| o.data.0.len()).collect());
                        let results = r
                            .objects
                            .iter()
                            .map(|o| {
                                arrived += 1;
                                let refused = refuse == Some(arrived - 1);
                                assert_eq!(Digest::of_bytes(&o.data.0), o.digest);
                                BlobBatchResult {
                                    digest: o.digest.clone(),
                                    accepted: !refused,
                                    reason: refused.then(|| "no manifest names it".to_string()),
                                }
                            })
                            .collect();
                        Response::BlobPutBatch(BlobPutBatchResponse {
                            schema_version: SchemaVersion::CURRENT,
                            results,
                            complete: complete_after == Some(seen.batches.len()),
                        })
                    }
                    Request::BlobPut(r) => {
                        log.lock().unwrap().singles += 1;
                        let end = r.offset + r.data.0.len() as u64;
                        if worker != Worker::Takes {
                            if r.offset == 0 {
                                staged.clear();
                            }
                            if r.offset == staged.len() as u64 {
                                staged.extend_from_slice(&r.data.0);
                            }
                            if end == r.total_size
                                && (worker == Worker::Refuses
                                    || Digest::of_bytes(&staged) != r.digest)
                            {
                                inbound
                                    .responder
                                    .fail(crate::error::ApiError::new(
                                        crate::error::ErrorCode::InvalidInput,
                                        "the bytes do not have that digest; send it again from the start",
                                    ))
                                    .await
                                    .unwrap();
                                continue;
                            }
                        }
                        Response::BlobPut(BlobPutResponse {
                            schema_version: SchemaVersion::CURRENT,
                            digest: r.digest.clone(),
                            received: end,
                            complete: end == r.total_size,
                        })
                    }
                    other => panic!("{other:?}"),
                };
                inbound.responder.respond(answer).await.unwrap();
            }
        });
        let connected = connect(
            ours,
            ClientConfig::new(
                cluster,
                me,
                CoordinatorEpoch(1),
                Membership {
                    member: WorkerId::parse("laptop").unwrap(),
                    key: group::test_key(),
                },
            ),
        )
        .await
        .unwrap();
        assert!(
            connected.client.blob_batch(),
            "both sides of this build agree"
        );
        let client = connected.client.clone().with_blob_batch(agreed);
        let local = Local::Exclusive(Arc::new(tokio::sync::RwLock::new(())).write_owned().await);
        let (_stop, mut stopping) = watch::channel(false);
        let lease = lease(&store, &mut stopping, local).await.unwrap();
        let outcome = send_files(
            &client,
            CoordinatorEpoch(1),
            &store,
            &SourceId::generate(),
            hashes,
            &mut stopping,
            &lease,
        )
        .await;
        drop((client, connected));
        peer.abort();
        let seen = std::mem::take(&mut *seen.lock().unwrap());
        (outcome, seen)
    }

    #[tokio::test]
    async fn many_small_files_take_one_request_per_batch() {
        let (outcome, seen) = deliver(100, 1000, 0, true, None, None).await;
        outcome.unwrap();
        assert_eq!(seen.singles, 0);
        assert_eq!(
            seen.batches.iter().map(Vec::len).collect::<Vec<_>>(),
            [32, 32, 32, 4]
        );
        // bigger ones: 100 KiB each, 5 to a request.
        let (outcome, seen) = deliver(10, 100 * 1024, 0, true, None, None).await;
        outcome.unwrap();
        assert_eq!(seen.batches.len(), 2);
        for batch in &seen.batches {
            assert!(batch.iter().sum::<usize>() <= BATCH_BYTES as usize);
        }
    }

    #[tokio::test]
    async fn a_file_over_the_small_size_goes_by_itself() {
        let (outcome, seen) = deliver(3, 1000, 1, true, None, None).await;
        outcome.unwrap();
        assert_eq!(seen.batches, [vec![1000, 1000, 1000]]);
        assert!(seen.singles >= 1);
    }

    #[tokio::test]
    async fn without_the_feature_every_file_goes_by_itself() {
        let (outcome, seen) = deliver(5, 1000, 0, false, None, None).await;
        outcome.unwrap();
        assert!(seen.batches.is_empty());
        assert_eq!(seen.singles, 5);
    }

    #[tokio::test]
    async fn a_refused_object_ends_the_delivery_with_the_reason() {
        let (outcome, seen) = deliver(40, 500, 0, true, Some(3), None).await;
        let message = format!("{:#}", outcome.unwrap_err());
        assert!(message.contains("no manifest names it"), "{message}");
        // (nothing more is sent after the batch that was refused)
        assert_eq!(seen.batches.len(), 1);
    }

    #[tokio::test]
    async fn nothing_more_is_sent_once_the_worker_says_the_source_is_whole() {
        let (outcome, seen) = deliver(100, 1000, 0, true, None, Some(1)).await;
        outcome.unwrap();
        assert_eq!(seen.batches.len(), 1);
        // (and the files over the small size are not sent either)
        let (outcome, seen) = deliver(100, 1000, 2, true, None, Some(1)).await;
        outcome.unwrap();
        assert_eq!((seen.batches.len(), seen.singles), (1, 0));
    }

    #[tokio::test]
    async fn a_corrupt_local_file_is_sent_once_refused_and_reported_as_before() {
        let (outcome, seen) = deliver_with(0, 0, 1, true, None, None, Worker::Checks).await;
        let message = format!("{:#}", outcome.unwrap_err());
        // (the file is looked at again after the refusal: the local failure
        // that opening it gave before, with the worker's refusal as context)
        assert!(message.contains("source blob digest mismatch"), "{message}");
        assert!(
            message.contains("the worker refused source blob"),
            "{message}"
        );
        // (sent through once: not again from the start, not for ever)
        let chunks =
            (SMALL_BLOB_MAX_BYTES as usize + 1).div_ceil(crate::protocol::chunk::MAX_CHUNK_BYTES);
        assert_eq!(seen.singles, chunks);
    }
    #[tokio::test]
    async fn a_refusal_of_a_good_local_file_stands_as_the_workers() {
        let (outcome, seen) = deliver_with(0, 0, 1, true, None, None, Worker::Refuses).await;
        let message = format!("{:#}", outcome.unwrap_err());
        assert!(message.contains("do not have that digest"), "{message}");
        assert!(
            !message.contains("source blob digest mismatch"),
            "{message}"
        );
        assert!(seen.singles >= 1);
    }
}

#[cfg(test)]
mod bundle_exports_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    async fn fixture() -> (tempfile::TempDir, SourceStore, Arc<Lease>) {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = SourceStore::open(dir.path()).unwrap();
        let (_stop, mut stopping) = watch::channel(false);
        let local = Local::Shared(Arc::new(tokio::sync::RwLock::new(())).read_owned().await);
        let lease = lease(&store, &mut stopping, local).await.unwrap();
        (dir, store, lease)
    }

    /// Run `work` for each of `sources` at once; returns the most that were
    /// inside at the same time.
    async fn most_inside(
        exports: &Arc<BundleExports>,
        store: &SourceStore,
        lease: &Arc<Lease>,
        sources: Vec<String>,
        work: impl Fn(&str) + Send + Sync + Clone + 'static,
    ) -> usize {
        let (inside, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let mut tasks = tokio::task::JoinSet::new();
        for source in sources {
            let (exports, store, lease) = (exports.clone(), store.clone(), lease.clone());
            let (inside, most, work) = (inside.clone(), most.clone(), work.clone());
            tasks.spawn(async move {
                let (_stop, mut stop) = watch::channel(false);
                let key = source.clone();
                with_bundles(&store, &exports, &key, &mut stop, &lease, move |_, _| {
                    most.fetch_max(inside.fetch_add(1, SeqCst) + 1, SeqCst);
                    work(&source);
                    inside.fetch_sub(1, SeqCst);
                    Ok(())
                })
                .await
                .unwrap();
            });
        }
        while tasks.join_next().await.is_some() {}
        most.load(SeqCst)
    }

    #[tokio::test]
    async fn exports_of_different_sources_overlap_up_to_the_bound() {
        let (_dir, store, lease) = fixture().await;
        let exports = Arc::new(BundleExports::new());
        let sources = (0..10).map(|i| format!("source-{i}")).collect();
        let most = most_inside(&exports, &store, &lease, sources, |_| {
            std::thread::sleep(Duration::from_millis(80))
        })
        .await;
        assert!(most > 1, "exports of different sources ran one by one");
        assert!(most <= BUNDLE_EXPORTS_AT_ONCE, "{most} exports at once");
        assert!(exports.sources.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn two_transfers_of_one_source_make_its_bundle_once() {
        let (_dir, store, lease) = fixture().await;
        let exports = Arc::new(BundleExports::new());
        let made = Arc::new(AtomicUsize::new(0));
        let counted = made.clone();
        let most = most_inside(
            &exports,
            &store,
            &lease,
            vec!["same".into(); 4],
            move |_| {
                // (the file the first one left is found by the next ones)
                if counted.load(SeqCst) == 0 {
                    std::thread::sleep(Duration::from_millis(60));
                    counted.fetch_add(1, SeqCst);
                }
            },
        )
        .await;
        assert_eq!((most, made.load(SeqCst)), (1, 1));
        assert!(exports.sources.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_sweep_waits_for_no_export_but_is_refused_while_one_runs() {
        let (_dir, store, lease) = fixture().await;
        let exports = Arc::new(BundleExports::new());
        let (entered, leave) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(std::sync::Barrier::new(2)),
        );
        let (e, l, s, x, le) = (
            entered.clone(),
            leave.clone(),
            store.clone(),
            exports.clone(),
            lease.clone(),
        );
        let export = tokio::spawn(async move {
            let (_stop, mut stop) = watch::channel(false);
            with_bundles(&s, &x, "a", &mut stop, &le, move |_, _| {
                e.notify_one();
                l.wait();
                Ok(())
            })
            .await
            .unwrap();
        });
        entered.notified().await;
        assert!(store.try_lock_bundles().unwrap().is_none());
        leave.wait();
        export.await.unwrap();
        assert!(store.try_lock_bundles().unwrap().is_some());
    }

    #[tokio::test]
    async fn a_dropped_wait_gives_the_source_slot_back() {
        let (_dir, store, lease) = fixture().await;
        let exports = Arc::new(BundleExports::new());
        let busy = ExportTurn {
            exports: exports.clone(),
            source: "a".into(),
            guard: Some(exports.slot_of("a").lock_owned().await),
            permit: None,
        };
        let (_stop_now, mut stop) = watch::channel(false);
        let waiting = {
            let (store, exports, lease) = (store.clone(), exports.clone(), lease.clone());
            tokio::spawn(async move {
                with_bundles(&store, &exports, "a", &mut stop, &lease, |_, _| Ok(())).await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        // The turn ends while the waiter still holds the slot, which is
        // woken but not run: the entry stays for it. The waiter is dropped
        // before it takes the slot, and must remove the entry.
        drop(busy);
        waiting.abort();
        assert!(waiting.await.unwrap_err().is_cancelled());
        assert!(exports.sources.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_stopped_wait_gives_the_source_slot_back() {
        let (_dir, store, lease) = fixture().await;
        let exports = Arc::new(BundleExports::new());
        let busy = exports.slot_of("a").lock_owned().await;
        let (stop_now, mut stop) = watch::channel(false);
        let waiting = {
            let (store, exports, lease) = (store.clone(), exports.clone(), lease.clone());
            tokio::spawn(async move {
                with_bundles(&store, &exports, "a", &mut stop, &lease, |_, _| Ok(())).await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        stop_now.send(true).unwrap();
        assert!(waiting.await.unwrap().is_err());
        drop(busy);
        exports.release("a");
        assert!(exports.sources.lock().unwrap().is_empty());
    }
}
