//! Live exchange for a step on a worker. The placement fixes the run and
//! workflow; no command from the worker supplies either scope.
use super::*;
use crate::ci::artifact_exchange::{CHUNK, MAX_FETCH_BYTES, MAX_RECEIPT_BYTES};
use crate::ids::Digest;
use crate::results::{
    plan::{judge_mismatch, Mismatch},
    store::{ArtifactState, Publish, StoreError},
    ResultStore,
};
use crate::storage::WorkflowUpload;
use crate::wire::{
    ArtifactAction, ArtifactAnswer, ArtifactExchangeResult, ArtifactIntent, Bytes, CiTask,
    ReceiptObject, WorkflowArtifactCommand, WorkflowArtifactRequest,
};
use local_ci::artifact_io::Receipt;
use std::io::{Read, Seek, SeekFrom};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

/// The most upload chunks one pass takes from a worker. A pass holds up the
/// other attempts of the tick while it runs: this many chunks of [`CHUNK`]
/// bytes keep it to a few MiB.
const UPLOAD_CHUNKS_PER_PASS: usize = 64;

/// The most download actions (catalogs and chunks of at most
/// [`MAX_FETCH_BYTES`]) one pass answers for a step, on a worker that agreed
/// the batch feature. Like an upload pass, it holds up the other attempts of
/// the tick while it runs, so it also stops after [`DOWNLOAD_PASS_TIME`].
const DOWNLOAD_ANSWERS_PER_PASS: usize = 64;
/// How long one download pass goes on answering, at most.
const DOWNLOAD_PASS_TIME: std::time::Duration = std::time::Duration::from_secs(1);

/// How long a download stream waits for the step to ask its next chunk
/// after an `AnswerNext` came back without one (a step on a busy machine
/// can be slow to take its answer), looking again with a `Poll`; then the
/// stream ends and the tick follows the step again.
const STREAM_IDLE: std::time::Duration = std::time::Duration::from_secs(2);
/// The first and the longest wait between those looks.
const STREAM_NAP_FIRST: std::time::Duration = std::time::Duration::from_millis(2);
const STREAM_NAP_LAST: std::time::Duration = std::time::Duration::from_millis(50);

/// The downloads that are answered outside the tick, one task per attempt
/// (spec 25.10). A tick moves a download on for at most one pass
/// ([`DOWNLOAD_PASS_TIME`]) and then waits for every other look of the
/// tick before the next pass: over the network that left the chunks of a
/// large file most of the time unasked. A stream answers the step's
/// chunks one after the other for as long as it asks them.
#[derive(Default)]
pub(super) struct DownloadStreams {
    /// The coordinator a stream's task holds; unset (no streams, every
    /// download in the tick's passes) until the resident sets it.
    me: std::sync::OnceLock<std::sync::Weak<Coordinator>>,
    /// The attempts whose download a stream answers now: the tick leaves
    /// their actions to it.
    running: std::sync::Mutex<std::collections::HashSet<AttemptId>>,
    /// Set when the tick loop stops ([`Coordinator::stop_download_streams`]).
    stopped: AtomicBool,
}

/// What a stream's time went to, for its line in the log.
struct StreamStats {
    started: Instant,
    chunks: u64,
    bytes: u64,
    /// Reading the chunks here (the published file, the receipt).
    reading: std::time::Duration,
    /// The `AnswerNext` calls: a chunk to the worker, and the step's next
    /// action back.
    calling: std::time::Duration,
    /// `AnswerNext` calls that came back without the next action.
    no_next: u64,
}

impl Default for StreamStats {
    fn default() -> Self {
        StreamStats {
            started: Instant::now(),
            chunks: 0,
            bytes: 0,
            reading: std::time::Duration::ZERO,
            calling: std::time::Duration::ZERO,
            no_next: 0,
        }
    }
}

impl DownloadStreams {
    fn running(&self) -> std::sync::MutexGuard<'_, std::collections::HashSet<AttemptId>> {
        self.running.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Takes an attempt out of [`DownloadStreams::running`] when its stream
/// ends, however it ends.
struct Streaming {
    coordinator: Arc<Coordinator>,
    attempt: AttemptId,
}

impl Drop for Streaming {
    fn drop(&mut self) {
        self.coordinator
            .download_streams
            .running()
            .remove(&self.attempt);
    }
}

/// How many times the staged bytes of one upload object are fetched again
/// from the start after they did not hash to its digest. A parent that
/// stopped between a chunk's write and its sync leaves a torn tail, which
/// one fetch from the start mends; a worker that serves other bytes every
/// time fails the action after these.
const STAGED_REFETCHES: u32 = 2;

/// The most files [`Coordinator::uploaded`] holds before it is cleared.
pub(super) const UPLOADED_CAP: usize = 1 << 16;

/// A receipt as published, parsed and hashed once for the `fetch`es that
/// read the same receipt one after another. It is used only for the very
/// bytes it was made of, so a published receipt that changed is parsed
/// anew.
pub(super) type ReceiptCache = Arc<std::sync::Mutex<Option<Arc<ParsedReceipt>>>>;

pub(super) struct ParsedReceipt {
    raw: String,
    receipt: Receipt,
    digest: Digest,
}

/// The receipt `raw` parsed, from `cache` when it holds these bytes.
fn parsed_receipt(
    cache: &ReceiptCache,
    raw: String,
) -> std::result::Result<Arc<ParsedReceipt>, StorageError> {
    let lock = || cache.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(hit) = lock().as_ref().filter(|p| p.raw == raw) {
        return Ok(Arc::clone(hit));
    }
    let receipt = serde_json::from_str(&raw).map_err(|e| StorageError::Corrupt(e.to_string()))?;
    let digest = Digest::of_bytes(raw.as_bytes());
    let parsed = Arc::new(ParsedReceipt {
        raw,
        receipt,
        digest,
    });
    *lock() = Some(Arc::clone(&parsed));
    Ok(parsed)
}

impl Coordinator {
    async fn artifact_call(
        &self,
        link: &dyn WorkerLink,
        a: &AttemptRecord,
        command: WorkflowArtifactCommand,
    ) -> Result<Option<ArtifactExchangeResult>> {
        let reading = matches!(&command, WorkflowArtifactCommand::Read { .. });
        let req = WorkflowArtifactRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            coordinator_epoch: self.epoch(),
            attempt_id: a.attempt_id.clone(),
            generation: a.generation,
            command,
        };
        match link.call(Request::WorkflowArtifact(req)).await {
            Ok(Response::WorkflowArtifact(r)) => Ok(Some(r.result)),
            Err(LinkError::Remote(e)) if e.code == ErrorCode::StaleEpoch => Err(self.fence()),
            Err(LinkError::Remote(e)) if reading && e.code == ErrorCode::InvalidInput => Err(
                CoordinatorError::Invalid("worker could not read the staged artifact".into()),
            ),
            _ => Ok(None),
        }
    }
    /// What the worker asks of the parent for a step, answered. Like every
    /// other answer of a worker, what it asks is applied (written here) only
    /// under the actor and while `asked` is still the worker's connection.
    pub(super) async fn follow_artifacts(
        &self,
        link: &dyn WorkerLink,
        live: &LiveAttempt,
        asked: &Attached,
    ) -> Result<()> {
        if !link.workflow_artifacts_negotiated() {
            return Ok(());
        }
        let Some(raw) = live.placement.as_ref().map(|p| &p.demand["payload"]) else {
            return Ok(());
        };
        if !raw["ci_task"]["artifact_workflow"].is_string() {
            return Ok(());
        }
        if self
            .download_streams
            .running()
            .contains(&live.record.attempt_id)
        {
            // A stream answers this step's download now.
            return Ok(());
        }
        let Some(ArtifactExchangeResult::Pending {
            action: Some(mut action),
        }) = self
            .artifact_call(link, &live.record, WorkflowArtifactCommand::Poll)
            .await?
        else {
            return Ok(());
        };
        // A worker that agreed the batch feature hands the step's next
        // action with each answer of a download: the pass goes on answering
        // them, up to its limits, instead of one action a tick.
        let batch = link.workflow_artifact_batch_negotiated();
        let started = Instant::now();
        let mut answered = 0usize;
        loop {
            if batch && self.stream_download(live, asked, &action) {
                return Ok(());
            }
            let key = action.key.clone();
            let Some(answer) = self.artifact_answer(link, live, raw, action, asked).await? else {
                return Ok(());
            };
            // The action is answered: its passes are over.
            self.forget_uploaded(&live.record.attempt_id);
            let downloading = matches!(
                answer,
                ArtifactAnswer::Catalog { .. } | ArtifactAnswer::Chunk { .. }
            );
            answered += 1;
            let more = batch
                && downloading
                && answered < DOWNLOAD_ANSWERS_PER_PASS
                && started.elapsed() < DOWNLOAD_PASS_TIME;
            if !more {
                let ack = self
                    .artifact_call(
                        link,
                        &live.record,
                        WorkflowArtifactCommand::Answer { key, answer },
                    )
                    .await?;
                if downloading && matches!(ack, Some(ArtifactExchangeResult::Accepted)) {
                    self.artifact_progress.store(true, Ordering::Relaxed);
                }
                return Ok(());
            }
            let Some(ArtifactExchangeResult::Pending { action: next }) = self
                .artifact_call(
                    link,
                    &live.record,
                    WorkflowArtifactCommand::AnswerNext { key, answer },
                )
                .await?
            else {
                return Ok(());
            };
            self.artifact_progress.store(true, Ordering::Relaxed);
            // Only a download goes on in this pass; anything else (an
            // upload, the step's next catalog) waits for the next poll.
            match next {
                Some(next) if matches!(next.intent, ArtifactIntent::Fetch { .. }) => action = next,
                _ => return Ok(()),
            }
        }
    }
    /// Answer the downloads of steps outside the tick from now on
    /// ([`DownloadStreams`]). Without it (a coordinator that only ticks, as
    /// in most tests) every download moves on in the tick's passes.
    pub fn enable_download_streams(self: &Arc<Self>) {
        let _ = self.download_streams.me.set(Arc::downgrade(self));
    }

    /// End the download streams at their next chunk, and start no more: the
    /// tick loop that follows the steps stopped. Whatever a stream left is
    /// the next coordinator's (or the next tick's) to answer.
    pub fn stop_download_streams(&self) {
        self.download_streams.stopped.store(true, Ordering::SeqCst);
    }

    /// How many download streams run now.
    pub fn download_streams_running(&self) -> usize {
        self.download_streams.running().len()
    }

    /// Hand the download `action` of a step to a stream of its own, which
    /// answers it and every chunk the step asks after it. `false` (the tick
    /// answers it) when streams are not enabled or stopped, the action is
    /// not a chunk, or a stream of the attempt runs already.
    fn stream_download(
        &self,
        live: &LiveAttempt,
        asked: &Attached,
        action: &ArtifactAction,
    ) -> bool {
        if !matches!(action.intent, ArtifactIntent::Fetch { .. })
            || self.download_streams.stopped.load(Ordering::SeqCst)
        {
            return false;
        }
        let Some(coordinator) = self.download_streams.me.get().and_then(|me| me.upgrade()) else {
            return false;
        };
        let attempt = live.record.attempt_id.clone();
        if !self.download_streams.running().insert(attempt.clone()) {
            return false;
        }
        let guard = Streaming {
            coordinator,
            attempt,
        };
        let (live, link, action) = (live.clone(), Arc::clone(asked), action.clone());
        tokio::spawn(async move {
            let coordinator = Arc::clone(&guard.coordinator);
            let mut stats = StreamStats::default();
            let ended = coordinator
                .streamed_download(live, link, action, &mut stats)
                .await;
            // One line a stream: what its time went to, for a download
            // that is slower than its network.
            eprintln!(
                "workflow artifact download stream of attempt {}: {} chunks, {} bytes in {} ms (reading {} ms, worker calls {} ms, {} answers with no next chunk), ended: {}",
                guard.attempt,
                stats.chunks,
                stats.bytes,
                stats.started.elapsed().as_millis(),
                stats.reading.as_millis(),
                stats.calling.as_millis(),
                stats.no_next,
                match &ended {
                    Ok(why) => why.to_string(),
                    Err(e) => e.to_string(),
                }
            );
            drop(guard);
        });
        true
    }

    /// Why a stream of an attempt on `link` may not go on: the streams were
    /// stopped, the coordinator is fenced, stopping or in its trial, or
    /// `link` is no longer the worker's connection.
    fn stream_stop(&self, worker: &WorkerId, link: &Attached) -> Option<&'static str> {
        if self.download_streams.stopped.load(Ordering::SeqCst) || self.stopping() {
            Some("stopped")
        } else if self.is_fenced() {
            Some("fenced")
        } else if self.in_trial() {
            Some("trial")
        } else if !self
            .attached_now(worker)
            .is_some_and(|now| Arc::ptr_eq(&now, link))
        {
            Some("connection replaced")
        } else {
            None
        }
    }

    /// The stream of [`Self::stream_download`]: `action` and the chunks the
    /// step asks after it, answered one after the other, each with the
    /// step's next action handed back (`AnswerNext`). It ends when the step
    /// asks something other than a chunk (the tick answers that), asks
    /// nothing for [`STREAM_IDLE`], or a call is not answered; the tick
    /// follows the step again from there. A chunk is only read here: like
    /// in a pass, nothing is written for it. Returns why it ended.
    async fn streamed_download(
        &self,
        live: LiveAttempt,
        link: Attached,
        mut action: ArtifactAction,
        stats: &mut StreamStats,
    ) -> Result<&'static str> {
        let Some(raw) = live.placement.as_ref().map(|p| p.demand["payload"].clone()) else {
            return Ok("no placement");
        };
        let worker = live.record.worker_id.clone();
        loop {
            if let Some(why) = self.stream_stop(&worker, &link) {
                return Ok(why);
            }
            let key = action.key.clone();
            let reading = Instant::now();
            let answer = self
                .artifact_answer(link.as_ref(), &live, &raw, action, &link)
                .await?;
            stats.reading += reading.elapsed();
            let Some(answer) = answer else {
                return Ok("chunk not answered");
            };
            if let ArtifactAnswer::Chunk { data } = &answer {
                stats.chunks += 1;
                stats.bytes += data.0.len() as u64;
            } else {
                // A failure: the step fails with it, nothing more to stream.
                self.artifact_call(
                    link.as_ref(),
                    &live.record,
                    WorkflowArtifactCommand::Answer { key, answer },
                )
                .await?;
                return Ok("chunk failed");
            }
            let calling = Instant::now();
            let handed = self
                .artifact_call(
                    link.as_ref(),
                    &live.record,
                    WorkflowArtifactCommand::AnswerNext {
                        key: key.clone(),
                        answer,
                    },
                )
                .await?;
            stats.calling += calling.elapsed();
            let Some(ArtifactExchangeResult::Pending { action: next }) = handed else {
                return Ok("answer not taken");
            };
            let next = match next {
                Some(next) => Some(next),
                None => {
                    stats.no_next += 1;
                    self.stream_next(&live, &link, &key).await?
                }
            };
            match next {
                Some(next) if matches!(next.intent, ArtifactIntent::Fetch { .. }) => action = next,
                // Anything else, or nothing, is the tick's again.
                Some(_) => return Ok("next action is not a chunk"),
                None => return Ok("no next chunk"),
            }
        }
    }

    /// The step's next action after `answered`, looked for with `Poll` for
    /// up to [`STREAM_IDLE`]: `None` when it asked nothing new by then.
    async fn stream_next(
        &self,
        live: &LiveAttempt,
        link: &Attached,
        answered: &Digest,
    ) -> Result<Option<ArtifactAction>> {
        let deadline = Instant::now() + STREAM_IDLE;
        let mut nap = STREAM_NAP_FIRST;
        loop {
            tokio::time::sleep(nap).await;
            nap = (nap * 2).min(STREAM_NAP_LAST);
            if self.stream_stop(&live.record.worker_id, link).is_some() {
                return Ok(None);
            }
            match self
                .artifact_call(link.as_ref(), &live.record, WorkflowArtifactCommand::Poll)
                .await?
            {
                Some(ArtifactExchangeResult::Pending {
                    action: Some(action),
                }) if &action.key != answered => return Ok(Some(action)),
                // Nothing, or still the answered action (the step has not
                // taken its answer yet).
                Some(ArtifactExchangeResult::Pending { .. }) if Instant::now() < deadline => {}
                _ => return Ok(None),
            }
        }
    }

    /// The answer to one action of a step, or `None` when nothing is
    /// answered (the next poll finds the same action).
    async fn artifact_answer(
        &self,
        link: &dyn WorkerLink,
        live: &LiveAttempt,
        raw: &serde_json::Value,
        action: ArtifactAction,
        asked: &Attached,
    ) -> Result<Option<ArtifactAnswer>> {
        match self.placed_artifact(link, live, raw, action, asked).await {
            Ok(answer) => Ok(answer),
            // What went wrong with this one action is the answer to it: the
            // step that asked fails, and the walk goes on to the next attempt.
            Err(e) => match action_failure(e)? {
                Failure::Answer(reason) => {
                    eprintln!(
                        "workflow artifact action of attempt {} failed: {reason}",
                        live.record.attempt_id
                    );
                    Ok(Some(ArtifactAnswer::Failed { reason }))
                }
                // Nothing is answered: the next poll finds the same action.
                Failure::Retry(why) => {
                    eprintln!(
                        "workflow artifact action of attempt {} is tried again: {why}",
                        live.record.attempt_id
                    );
                    Ok(None)
                }
            },
        }
    }
    /// The action of a step, in the run and workflow its placement fixed.
    async fn placed_artifact(
        &self,
        link: &dyn WorkerLink,
        live: &LiveAttempt,
        raw: &serde_json::Value,
        action: ArtifactAction,
        asked: &Attached,
    ) -> Result<Option<ArtifactAnswer>> {
        let invalid = |s: &str| CoordinatorError::Invalid(s.into());
        let payload: AttemptPayload = serde_json::from_value(raw.clone())
            .map_err(|e| CoordinatorError::Invalid(e.to_string()))?;
        if payload_hash(&payload).ok().as_ref() != Some(&live.record.payload_hash) {
            return Err(invalid("artifact placement payload mismatch"));
        }
        let ci = payload
            .ci_task
            .ok_or_else(|| invalid("artifact placement is not a CI task"))?;
        let workflow = ci
            .artifact_workflow
            .clone()
            .ok_or_else(|| invalid("artifact placement has no workflow"))?;
        self.process_artifact(
            link,
            &live.record,
            payload.run_id,
            workflow,
            ci,
            action,
            asked,
        )
        .await
    }
    /// `None` when nothing is answered: also when the connection that asked
    /// is gone, and then nothing was written either.
    #[allow(clippy::too_many_arguments)]
    async fn process_artifact(
        &self,
        link: &dyn WorkerLink,
        a: &AttemptRecord,
        run: RunId,
        workflow: String,
        ci: CiTask,
        action: ArtifactAction,
        asked: &Attached,
    ) -> Result<Option<ArtifactAnswer>> {
        let attempt = a.attempt_id.clone();
        match action.intent {
            ArtifactIntent::Catalog {
                name,
                pattern,
                receipt_objects,
            } => {
                let Some(_actor) = self.answered(&a.worker_id, asked).await? else {
                    return Ok(None);
                };
                let entries = self
                    .db(move |s| {
                        s.workflow_download(
                            &run,
                            &workflow,
                            &attempt,
                            &action.key,
                            name,
                            pattern,
                            receipt_objects,
                        )
                    })
                    .await?;
                Ok(entries.map(|artifacts| ArtifactAnswer::Catalog { artifacts }))
            }
            ArtifactIntent::Fetch {
                producer,
                name,
                version,
                digest,
                offset,
                max_bytes,
            } => {
                let limit = max_bytes.unwrap_or(CHUNK as u32).min(MAX_FETCH_BYTES);
                if limit == 0 {
                    return Err(CoordinatorError::Invalid("empty artifact fetch".into()));
                }
                let cache = Arc::clone(&self.fetched_receipt);
                let data = self
                    .db(move |s| {
                        let raw =
                            s.workflow_version_json(&run, &workflow, &name, version, &producer)?;
                        // A download reads a file or a receipt object in
                        // many fetches: the receipt is parsed (and hashed)
                        // once for them, not once per chunk.
                        let parsed = parsed_receipt(&cache, raw)?;
                        let Some(f) =
                            parsed.receipt.files.iter().find(|f| {
                                digest.as_str().strip_prefix("sha256:") == Some(&f.sha256)
                            })
                        else {
                            // The receipt itself, which a catalog listed as
                            // an object (`workflow_download`).
                            if parsed.digest != digest {
                                return Err(StorageError::Invalid(
                                    "digest not in workflow receipt".into(),
                                ));
                            }
                            let raw = parsed.raw.as_bytes();
                            if offset >= raw.len() as u64 {
                                return Err(StorageError::Invalid(
                                    "invalid artifact read offset".into(),
                                ));
                            }
                            let from = offset as usize;
                            let to = raw.len().min(from + limit as usize);
                            return Ok(Bytes(raw[from..to].to_vec()));
                        };
                        if offset >= f.size {
                            return Err(StorageError::Invalid(
                                "invalid artifact read offset".into(),
                            ));
                        }
                        let files = ResultStore::open_read_only(&s.state_dir().join("results"))
                            .map_err(published_error)?;
                        let mut src = files
                            .open_artifact(&producer, &digest, f.size)
                            .map_err(published_error)?;
                        src.seek(SeekFrom::Start(offset))?;
                        let mut data = vec![0; (f.size - offset).min(u64::from(limit)) as usize];
                        src.read_exact(&mut data)?;
                        Ok(Bytes(data))
                    })
                    .await?;
                Ok(Some(ArtifactAnswer::Chunk { data }))
            }
            ArtifactIntent::Upload {
                receipt,
                overwrite,
                receipt_object,
            } => {
                // Held while this writes, and let go while the worker is
                // asked for a chunk.
                let Some(actor) = self.answered(&a.worker_id, asked).await? else {
                    return Ok(None);
                };
                let mut actor = Some(actor);
                let state = self.store.state_dir().to_owned();
                let results = state.join("results");
                let files = tokio::task::spawn_blocking(move || ResultStore::open(&results))
                    .await
                    .map_err(|_| CoordinatorError::Aborted)?
                    .map_err(|e| CoordinatorError::Results(e.to_string()))?;
                // Chunks this pass took from the worker: of the receipt
                // object first, then of the files.
                let mut taken = 0usize;
                let receipt: Receipt = match &receipt_object {
                    None => serde_json::from_value(receipt).map_err(|_| {
                        CoordinatorError::Invalid("invalid artifact receipt".into())
                    })?,
                    Some(object) => {
                        let Some(bytes) = self
                            .upload_receipt(
                                link,
                                a,
                                asked,
                                &action.key,
                                object,
                                &files,
                                &mut actor,
                                &mut taken,
                            )
                            .await?
                        else {
                            return Ok(None);
                        };
                        serde_json::from_slice(&bytes).map_err(|_| {
                            CoordinatorError::Invalid("invalid artifact receipt".into())
                        })?
                    }
                };
                if actor.is_none() {
                    let Some(again) = self.answered(&a.worker_id, asked).await? else {
                        return Ok(None);
                    };
                    actor = Some(again);
                }
                let verified = receipt.clone();
                let wf = workflow.clone();
                let declaring = attempt.clone();
                let checking = files.clone();
                tokio::task::spawn_blocking(move || {
                    verify_manifest(&state, &checking, &declaring, &ci, &wf, &verified)
                })
                .await
                .map_err(|_| CoordinatorError::Aborted)??;
                let declarations = receipt.clone();
                let scope = workflow.clone();
                let run_id = run.clone();
                let key = action.key.clone();
                let producer = attempt.clone();
                self.db(move |s| {
                    s.reserve_workflow_files(
                        WorkflowUpload {
                            run: &run_id,
                            workflow: &scope,
                            producer: &producer,
                            key: &key,
                            overwrite,
                            receipt: declarations,
                        },
                        wall_ms(),
                    )
                })
                .await?;
                // Take at most `UPLOAD_CHUNKS_PER_PASS` chunks this pass so
                // lease renewal of other attempts always gets a turn, and ask
                // for the next pass before the heartbeat: one chunk per
                // heartbeat made a coverage report of a thousand small files
                // take well over an hour. The synced part determines the next
                // offset after a lost reply or parent restart.
                // The files this pass hashed to their digests, by SHA-256:
                // `publish_workflow_artifact_checked` does not hash them
                // again (it does those of earlier passes).
                let mut fresh = std::collections::HashMap::new();
                for f in &receipt.files {
                    let digest = Digest::parse(&format!("sha256:{}", f.sha256))
                        .map_err(|e| CoordinatorError::Invalid(e.to_string()))?;
                    let size = f.size;
                    // A file that an earlier pass of this process published
                    // or hashed is not hashed again by every pass (that is
                    // all the files over again, as many times as there are
                    // passes). `publish_workflow_artifact_checked` hashes
                    // every such file once more before it records any.
                    if self.is_uploaded(&attempt, &digest) {
                        continue;
                    }
                    let p = files.clone();
                    let d = digest.clone();
                    let producer = attempt.clone();
                    let (status, stamp) = tokio::task::spawn_blocking(move || {
                        let status = p.artifact_state(&producer, &d, size)?;
                        // Hashed just now: what the name holds is noted, so
                        // the publication does not hash it once more.
                        let stamp = match status {
                            ArtifactState::Published => p.published_stamp(&producer, &d)?,
                            ArtifactState::Partial(_) => None,
                        };
                        Ok::<_, StoreError>((status, stamp))
                    })
                    .await
                    .map_err(|_| CoordinatorError::Aborted)?
                    .map_err(|e| CoordinatorError::Results(e.to_string()))?;
                    let ArtifactState::Partial(mut offset) = status else {
                        if let Some(stamp) = stamp {
                            fresh.insert(f.sha256.clone(), stamp);
                        }
                        self.note_uploaded(&attempt, &digest);
                        continue;
                    };
                    loop {
                        if taken == UPLOAD_CHUNKS_PER_PASS {
                            self.artifact_progress.store(true, Ordering::Relaxed);
                            return Ok(None);
                        }
                        // The actor is held while the part is written, and let
                        // go while the worker is asked for the chunk.
                        let data = if offset < size {
                            let cmd = WorkflowArtifactCommand::Read {
                                key: action.key.clone(),
                                digest: digest.clone(),
                                offset,
                            };
                            drop(actor.take());
                            let Some(ArtifactExchangeResult::Chunk { data }) =
                                self.artifact_call(link, a, cmd).await?
                            else {
                                return Ok(None);
                            };
                            let Some(again) = self.answered(&a.worker_id, asked).await? else {
                                return Ok(None);
                            };
                            actor = Some(again);
                            if data.0.len() as u64 != (size - offset).min(CHUNK as u64) {
                                return Err(CoordinatorError::Invalid(
                                    "worker returned incorrect artifact chunk length".into(),
                                ));
                            }
                            data.0
                        } else {
                            if actor.is_none() {
                                let Some(again) = self.answered(&a.worker_id, asked).await? else {
                                    return Ok(None);
                                };
                                actor = Some(again);
                            }
                            Vec::new()
                        };
                        taken += 1;
                        let p = files.clone();
                        let producer = attempt.clone();
                        let d = digest.clone();
                        let (end, mismatch, stamp) = tokio::task::spawn_blocking(move || {
                            let end = p
                                .append_part(&producer, &d, offset, &data)
                                .map_err(store_error)?;
                            if end == size {
                                if let Publish::Mismatch { whole } = p
                                    .publish_artifact_unsynced(&producer, &d, size)
                                    .map_err(store_error)?
                                {
                                    return Ok((end, Some(whole), None));
                                }
                                // Published: its bytes hashed to the digest.
                                let stamp =
                                    p.published_stamp(&producer, &d).map_err(store_error)?;
                                return Ok((end, None, stamp));
                            }
                            Ok::<_, StorageError>((end, None, None))
                        })
                        .await
                        .map_err(|_| CoordinatorError::Aborted)??;
                        if let Some(whole) = mismatch {
                            // The `.part` is gone (`publish` discarded it).
                            self.staged_mismatch(&attempt, &digest, whole, "artifact")?;
                            offset = 0;
                            continue;
                        }
                        if let Some(stamp) = stamp {
                            fresh.insert(f.sha256.clone(), stamp);
                        }
                        if end >= size {
                            self.staged_verified(&attempt, &digest);
                            self.note_uploaded(&attempt, &digest);
                            break;
                        }
                        offset = end;
                    }
                }
                // Every file is published (a pass that has more to take
                // returned above), so the receipt is published by this pass.
                // The names this upload gave its files become durable here,
                // once for all of them, before the receipt names them (the
                // files' bytes were synced before they were named). A file
                // named by an earlier pass or process is in the same
                // directories, and `publish_workflow_artifact_checked`
                // hashes it once more before its record; one this pass
                // hashed (in `fresh`) only has to be the same file still.
                let p = files.clone();
                let producer = attempt.clone();
                blocking(move || p.sync_published(&producer)).await?;
                let sizes: Vec<(String, u64)> = receipt
                    .files
                    .iter()
                    .map(|f| (f.sha256.clone(), f.size))
                    .collect();
                let published = self
                    .db({
                        let (run, workflow, producer, key, receipt) = (
                            run.clone(),
                            workflow.clone(),
                            attempt.clone(),
                            action.key.clone(),
                            receipt.clone(),
                        );
                        move |s| {
                            s.publish_workflow_artifact_checked(
                                WorkflowUpload {
                                    run: &run,
                                    workflow: &workflow,
                                    producer: &producer,
                                    key: &key,
                                    overwrite,
                                    receipt,
                                },
                                &fresh,
                                wall_ms(),
                            )
                        }
                    })
                    .await;
                let version = match published {
                    Ok(v) => v.receipt.version,
                    // A file that an earlier pass published was damaged or
                    // removed since, and was not hashed again: hash them all
                    // as a pass without the skip would, which removes a
                    // damaged one and has the next pass fetch it again.
                    Err(CoordinatorError::Storage(StorageError::Invalid(why)))
                        if why == "artifact bytes failed verification"
                            && self.uploaded_any(&attempt) =>
                    {
                        self.forget_uploaded(&attempt);
                        let mut repaired = false;
                        for (sha, size) in sizes {
                            let digest = Digest::parse(&format!("sha256:{sha}"))
                                .map_err(|e| CoordinatorError::Invalid(e.to_string()))?;
                            let (p, producer) = (files.clone(), attempt.clone());
                            let state =
                                blocking(move || p.artifact_state(&producer, &digest, size))
                                    .await?;
                            repaired |= state != ArtifactState::Published;
                        }
                        if !repaired {
                            return Err(CoordinatorError::Storage(StorageError::Invalid(why)));
                        }
                        self.artifact_progress.store(true, Ordering::Relaxed);
                        return Ok(None);
                    }
                    Err(e) => return Err(e),
                };
                // The receipt is in the database now; the copy that arrived
                // has done its work. One that is left (a failed action, a
                // crash here) goes with the attempt's `tmp` directory.
                if let Some(object) = receipt_object {
                    let producer = a.attempt_id.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        files.discard_receipt(&producer, &object.digest)
                    })
                    .await;
                }
                Ok(Some(ArtifactAnswer::Uploaded { version }))
            }
        }
    }
}

impl Coordinator {
    /// The bytes of a receipt the worker sent as an object, once they have
    /// all arrived and hash to its digest. They arrive in the attempt's
    /// `tmp` directory over as many passes as they take, in chunks counted
    /// in `taken` like the files'. `None` when this pass is done before
    /// them, or the connection that asked is gone.
    #[allow(clippy::too_many_arguments)]
    async fn upload_receipt<'a>(
        &'a self,
        link: &dyn WorkerLink,
        a: &AttemptRecord,
        asked: &Attached,
        key: &Digest,
        object: &ReceiptObject,
        files: &ResultStore,
        actor: &mut Option<tokio::sync::MutexGuard<'a, ()>>,
        taken: &mut usize,
    ) -> Result<Option<Vec<u8>>> {
        let size = object.size;
        if size == 0 || size > MAX_RECEIPT_BYTES {
            return Err(CoordinatorError::Invalid(
                "artifact receipt exceeds transfer limits".into(),
            ));
        }
        let (producer, digest) = (a.attempt_id.clone(), object.digest.clone());
        let (s, p, d) = (files.clone(), producer.clone(), digest.clone());
        let mut offset = blocking(move || s.receipt_len(&p, &d, size)).await?;
        // Every byte that is there was written by this call.
        let mut whole = offset == 0;
        loop {
            while offset < size {
                if *taken == UPLOAD_CHUNKS_PER_PASS {
                    self.artifact_progress.store(true, Ordering::Relaxed);
                    return Ok(None);
                }
                let cmd = WorkflowArtifactCommand::Read {
                    key: key.clone(),
                    digest: digest.clone(),
                    offset,
                };
                drop(actor.take());
                let Some(ArtifactExchangeResult::Chunk { data }) =
                    self.artifact_call(link, a, cmd).await?
                else {
                    return Ok(None);
                };
                let Some(again) = self.answered(&a.worker_id, asked).await? else {
                    return Ok(None);
                };
                *actor = Some(again);
                if data.0.len() as u64 != (size - offset).min(CHUNK as u64) {
                    return Err(CoordinatorError::Invalid(
                        "worker returned incorrect artifact chunk length".into(),
                    ));
                }
                *taken += 1;
                let (s, p, d) = (files.clone(), producer.clone(), digest.clone());
                offset = blocking(move || s.append_receipt(&p, &d, offset, &data.0)).await?;
            }
            let (s, p, d) = (files.clone(), producer.clone(), digest.clone());
            if let Some(bytes) = blocking(move || s.arrived_receipt(&p, &d, size)).await? {
                self.staged_verified(&producer, &digest);
                return Ok(Some(bytes));
            }
            // The arrived bytes are gone (`arrived_receipt` discarded them).
            self.staged_mismatch(&producer, &digest, whole, "artifact receipt")?;
            offset = 0;
            whole = true;
        }
    }

    fn is_uploaded(&self, attempt: &AttemptId, digest: &Digest) -> bool {
        let uploaded = self.uploaded.lock().unwrap_or_else(|e| e.into_inner());
        !uploaded.is_empty() && uploaded.contains(&(attempt.clone(), digest.clone()))
    }

    fn uploaded_any(&self, attempt: &AttemptId) -> bool {
        let uploaded = self.uploaded.lock().unwrap_or_else(|e| e.into_inner());
        uploaded.iter().any(|(a, _)| a == attempt)
    }

    fn note_uploaded(&self, attempt: &AttemptId, digest: &Digest) {
        let mut uploaded = self.uploaded.lock().unwrap_or_else(|e| e.into_inner());
        if uploaded.len() >= UPLOADED_CAP {
            uploaded.clear();
        }
        uploaded.insert((attempt.clone(), digest.clone()));
    }

    fn forget_uploaded(&self, attempt: &AttemptId) {
        let mut uploaded = self.uploaded.lock().unwrap_or_else(|e| e.into_inner());
        if !uploaded.is_empty() {
            uploaded.retain(|(a, _)| a != attempt);
        }
    }

    /// Staged bytes of the upload object `digest` of `attempt` did not hash
    /// to it, and are discarded: `Ok` to fetch them again from the start,
    /// as the collection of a result does (`judge_mismatch`), or the verdict
    /// on the action. Bytes this call wrote whole are the worker's, and so
    /// are those of a fetch after [`STAGED_REFETCHES`] fetches again.
    fn staged_mismatch(
        &self,
        attempt: &AttemptId,
        digest: &Digest,
        whole: bool,
        what: &str,
    ) -> Result<()> {
        let mut seen = self
            .staged_refetches
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let key = (attempt.clone(), digest.clone());
        let fetches = seen.entry(key.clone()).or_default();
        *fetches += 1;
        let fetches = *fetches;
        if judge_mismatch(whole) == Mismatch::Refetch && fetches <= STAGED_REFETCHES {
            eprintln!(
                "staged bytes of {what} {digest} of attempt {attempt} do not hash to it: fetched again from the start"
            );
            return Ok(());
        }
        seen.remove(&key);
        Err(CoordinatorError::Invalid(format!(
            "uploaded {what} digest mismatch {fetches} times: the worker does not send the bytes of {digest}"
        )))
    }

    /// The staged bytes of `digest` of `attempt` were verified.
    fn staged_verified(&self, attempt: &AttemptId, digest: &Digest) {
        let mut seen = self
            .staged_refetches
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !seen.is_empty() {
            seen.remove(&(attempt.clone(), digest.clone()));
        }
    }
}

/// A call of the result store, off the async threads.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> std::result::Result<T, StoreError> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|_| CoordinatorError::Aborted)?
        .map_err(|e| CoordinatorError::Storage(store_error(e)))
}

/// A failure of the result store is a fault of this machine, not a verdict
/// on the bytes: the same call may succeed at the next poll. A length the
/// store did not expect is one too, as the next poll reads it again.
fn store_error(e: StoreError) -> StorageError {
    match e {
        StoreError::Io(e) => StorageError::Io(e),
        StoreError::BadName(_) => StorageError::Invalid(e.to_string()),
        StoreError::Offset { .. } | StoreError::Crash(_) => {
            StorageError::Io(std::io::Error::other(e.to_string()))
        }
    }
}

/// Opening a published file for a reader also gives two verdicts: the file
/// is not there, or it is not the one its receipt names.
fn published_error(e: StoreError) -> StorageError {
    match e {
        StoreError::Io(e) if e.kind() == std::io::ErrorKind::NotFound => StorageError::NotFound {
            what: "published artifact file".into(),
        },
        StoreError::Io(e) if e.kind() == std::io::ErrorKind::InvalidData => {
            StorageError::Corrupt(e.to_string())
        }
        e => store_error(e),
    }
}

/// What one failed action comes to when the walk goes on.
#[derive(Debug, PartialEq, Eq)]
enum Failure {
    /// The verdict on the action: its step fails with this reason.
    Answer(String),
    /// A fault that may be gone at the next poll. Nothing is answered.
    Retry(String),
}

/// What one failed action answers its step, or the error that stops the
/// walk: this process is not the coordinator any more, or its database (not
/// one row or one file of it) cannot be used now. Such an error says nothing
/// about the action, which is asked again by the next poll. So is one that
/// came from reading or writing a file, which is only not answered.
fn action_failure(e: CoordinatorError) -> Result<Failure> {
    match e {
        CoordinatorError::Fenced(_)
        | CoordinatorError::Aborted
        | CoordinatorError::Storage(
            StorageError::Sqlite(_)
            | StorageError::Busy
            | StorageError::Incompatible(_)
            | StorageError::MigrationRefused(_)
            | StorageError::KindMismatch { .. }
            | StorageError::Locked(_)
            | StorageError::StaleEpoch { .. }
            | StorageError::Closed
            | StorageError::Panicked,
        ) => Err(e),
        CoordinatorError::Results(_)
        | CoordinatorError::Storage(
            StorageError::Io(_)
            | StorageError::SourceBusy
            | StorageError::Overloaded(_)
            | StorageError::AttemptIdInUse(_)
            | StorageError::Capacity { .. }
            | StorageError::AttemptRecords(_),
        ) => Ok(Failure::Retry(e.to_string())),
        CoordinatorError::Invalid(reason)
        | CoordinatorError::Storage(StorageError::Invalid(reason)) => Ok(Failure::Answer(reason)),
        CoordinatorError::Storage(
            StorageError::Corrupt(_)
            | StorageError::NotFound { .. }
            | StorageError::Immutable(_)
            | StorageError::PayloadConflict(_)
            | StorageError::LocatorPendingDelete(_)
            | StorageError::Retired(_)
            | StorageError::LiveAttemptExists(_)
            | StorageError::LeaseNotRenewable(_)
            | StorageError::Transition(_)
            | StorageError::IllegalState { .. }
            | StorageError::SecretUnavailable,
        ) => Ok(Failure::Answer(e.to_string())),
    }
}

/// A digest names bytes of one length. A declaration that gives it another
/// length than the file this producer already published under it, or two
/// lengths at once, is refused here: the published file is left as it is.
/// A published file of another length that does not hash to its digest was
/// damaged where it lay and refuses nothing: the upload replaces it.
fn declared_sizes(files: &ResultStore, producer: &AttemptId, receipt: &Receipt) -> Result<()> {
    let invalid = |s: &str| CoordinatorError::Invalid(s.into());
    let mut sizes = BTreeMap::new();
    for f in &receipt.files {
        let digest = Digest::parse(&format!("sha256:{}", f.sha256))
            .map_err(|_| invalid("invalid file digest"))?;
        if *sizes.entry(f.sha256.as_str()).or_insert(f.size) != f.size {
            return Err(invalid("artifact declares one digest with two sizes"));
        }
        let results = |e: StoreError| CoordinatorError::Results(e.to_string());
        let Some(len) = files.published_len(producer, &digest).map_err(results)? else {
            continue;
        };
        if len != f.size
            && files
                .verify_artifact(producer, &digest, len)
                .map_err(results)?
        {
            return Err(invalid(
                "artifact size conflicts with the published file of its digest",
            ));
        }
    }
    Ok(())
}

fn verify_manifest(
    state: &std::path::Path,
    files: &ResultStore,
    producer: &AttemptId,
    ci: &CiTask,
    workflow: &str,
    receipt: &Receipt,
) -> Result<()> {
    let invalid = |s: &str| CoordinatorError::Invalid(s.into());
    local_ci::artifact::validate_name(&receipt.name).map_err(CoordinatorError::Invalid)?;
    if receipt.files.is_empty() || receipt.files.len() > crate::outputs::MAX_FILES {
        return Err(invalid("invalid artifact file count"));
    }
    let mut total = 0u64;
    let mut paths = BTreeSet::new();
    for f in &receipt.files {
        if !crate::outputs::valid_path(&f.path) || !paths.insert(&f.path) {
            return Err(invalid("invalid artifact path"));
        }
        Digest::parse(&format!("sha256:{}", f.sha256))
            .map_err(|_| invalid("invalid file digest"))?;
        total = total
            .checked_add(f.size)
            .filter(|v| *v <= crate::outputs::MAX_BUNDLE_BYTES)
            .ok_or_else(|| invalid("artifact exceeds size limit"))?;
    }
    declared_sizes(files, producer, receipt)?;
    let bytes = crate::ci::advance::plan_bytes(state, &ci.plan_digest)
        .map_err(CoordinatorError::Results)?;
    let plan: local_ci::FrozenPlan =
        serde_json::from_slice(&bytes).map_err(|e| CoordinatorError::Results(e.to_string()))?;
    let origin = ci
        .dispatch
        .as_ref()
        .map(|d| {
            crate::ci::execute::decode_dispatch(d, &ci.task_id).map(|d| d.origin().to_string())
        })
        .transpose()
        .map_err(CoordinatorError::Invalid)?;
    let task = plan
        .task(origin.as_deref().unwrap_or(&ci.task_id))
        .ok_or_else(|| invalid("missing artifact producer task"))?;
    if plan.digest != receipt.plan_digest
        || task.workflow != workflow
        || !task
            .jobs
            .iter()
            .any(|j| format!("{workflow}::{j}") == receipt.job)
    {
        return Err(invalid(
            "artifact receipt does not belong to the placed job",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Error, ErrorKind};

    fn storage(e: StorageError) -> Result<Failure> {
        action_failure(CoordinatorError::Storage(e))
    }

    #[test]
    fn a_fault_of_the_store_is_tried_again_and_a_verdict_is_answered() {
        let retried = |r: Result<Failure>| matches!(r, Ok(Failure::Retry(_)));
        let answered = |r: Result<Failure>| matches!(r, Ok(Failure::Answer(_)));
        let io = |kind: ErrorKind| StoreError::Io(Error::new(kind, "file"));
        // The walk stops.
        assert!(action_failure(CoordinatorError::Aborted).is_err());
        assert!(action_failure(CoordinatorError::Fenced(CoordinatorEpoch(1))).is_err());
        assert!(storage(StorageError::Busy).is_err());
        assert!(storage(StorageError::Closed).is_err());
        // The action is left for the next poll.
        assert!(retried(storage(StorageError::SourceBusy)));
        assert!(retried(storage(StorageError::Io(Error::other("disk")))));
        assert!(retried(action_failure(CoordinatorError::Results(
            "disk".into()
        ))));
        assert!(retried(storage(store_error(io(ErrorKind::NotFound)))));
        assert!(retried(storage(store_error(StoreError::Offset {
            want: 1,
            have: 2
        }))));
        assert!(retried(storage(published_error(io(
            ErrorKind::PermissionDenied
        )))));
        // The step fails.
        assert_eq!(
            action_failure(CoordinatorError::Invalid("bad".into())).unwrap(),
            Failure::Answer("bad".into())
        );
        assert_eq!(
            storage(StorageError::Invalid("bad".into())).unwrap(),
            Failure::Answer("bad".into())
        );
        assert!(answered(storage(StorageError::Corrupt("digest".into()))));
        assert!(answered(storage(StorageError::Immutable("v1".into()))));
        assert!(answered(storage(StorageError::NotFound {
            what: "blob".into()
        })));
        assert!(answered(storage(store_error(StoreError::BadName(
            "..".into()
        )))));
        assert!(answered(storage(published_error(io(ErrorKind::NotFound)))));
        assert!(answered(storage(published_error(io(
            ErrorKind::InvalidData
        )))));
    }
}
