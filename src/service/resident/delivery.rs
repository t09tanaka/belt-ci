//! Independent, bounded delivery jobs for one verified worker connection.
//! A future connection owner can use these jobs without routing source IO through ticks.
use super::*;
use crate::coordinator::InputGate;

/// How long an idle delivery loop sleeps when nothing woke it. Every change it
/// acts on wakes it at once (a commit that changed a row of a table it reads,
/// `storage::db::WORK_TABLES`, or a change of the connection's gate); this bounds what no wake covers (a preference running
/// out, a notification lost to a bug) to one pass a second, and a pass that
/// finds nothing to do only reads.
const FALLBACK: Duration = Duration::from_millis(1000);
/// The first wait after a source that could not be delivered; it doubles up to
/// `FALLBACK` while the same source keeps failing.
const RETRY: Duration = Duration::from_millis(100);
/// The longest wait before the input of a run that keeps failing to reach
/// this worker is tried again (see [`Failures`]).
const RETRY_CAP: Duration = Duration::from_secs(30);
/// The run is told (event `source_delivery_failed`) once at least this many
/// tries in a row failed over at least `TELL_LASTED`, and again each time the
/// count doubles. The time keeps a short trouble quiet: the store busy for a
/// retention pass of a few seconds fails three tries within half a second.
const TELL_AFTER: u32 = 3;
const TELL_LASTED: Duration = Duration::from_secs(10);
/// How many runs' inputs are brought to one worker side by side. Each is
/// bundled and sent on its own; what they share (the source store's bundle
/// lock, the worker's link) is taken for a moment at a time.
const DELIVERIES: usize = 4;
/// The event a run is told by that its input keeps failing to reach a worker.
pub(crate) const DELIVERY_FAILED_EVENT: &str = "source_delivery_failed";
/// The longest reason a failure is logged and told with, in characters.
const REASON_MAX: usize = 500;

/// Why the input of a run is not delivered this pass: the source store is
/// busy, or the source of the run, or the source itself, is not available.
enum Unready {
    Busy(String),
    Run(String),
    Source(String),
}

pub(super) async fn sources(
    coordinator: Arc<Coordinator>,
    capture: Arc<CapturedInputs>,
    worker: crate::protocol::Client,
    worker_id: WorkerId,
    gate: Arc<InputGate>,
    mut input_stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut queued_cursor = None;
    let mut live_cursor = None;
    let chains = std::sync::Mutex::new(TransferChains::default());
    let failures = std::sync::Mutex::new(Failures::default());
    let mut commits = coordinator.store().subscribe_work_changes();
    let mut gate_changes = gate.subscribe();
    let mut backoff = RETRY;
    let mut delay = Duration::ZERO;
    loop {
        if *input_stop.borrow() {
            return Ok(());
        }
        tokio::select! {
            _=input_stop.changed()=>return Ok(()),
            _=commits.changed()=>{},
            _=gate_changes.changed()=>{},
            _=tokio::time::sleep(delay)=>{},
        }
        // Seen before the pass reads anything: a change made during the pass
        // wakes the next wait at once.
        commits.borrow_and_update();
        gate_changes.borrow_and_update();
        delay = FALLBACK;
        let owner = coordinator.clone();
        let id = worker_id.clone();
        let snapshot = gate.placement_inputs();
        let generation = snapshot.generation;
        let ready = snapshot.ready;
        let needed =
            tokio::task::spawn_blocking(move || -> crate::storage::Result<Vec<(RunId, bool)>> {
                let runs: Vec<RunId> = ready.into_iter().map(|input| input.run_id).collect();
                let needs = owner.store().input_needs(&runs, &id)?;
                Ok(runs
                    .into_iter()
                    .zip(needs)
                    .filter(|(_, (queued, live))| *queued || *live)
                    .map(|(run, (queued, _))| (run, queued))
                    .collect())
            })
            .await??;
        gate.retain(|i| needed.iter().any(|(run, _)| run == &i.run_id));
        for (run, queued) in &needed {
            if !queued {
                gate.evaluated(generation, run);
            }
        }
        if gate.snapshot().len() >= 64 && !gate.evict_evaluated() {
            continue;
        }
        let owner = coordinator.clone();
        let id = worker_id.clone();
        let (live, queued) = tokio::task::spawn_blocking(move || -> crate::storage::Result<_> {
            Ok((
                owner.store().input_page(live_cursor, 64, Some(&id))?,
                owner.store().input_page(queued_cursor, 64, None)?,
            ))
        })
        .await??;
        let more = live.len() >= 64 || queued.len() >= 64;
        live_cursor = live.last().map(|(cursor, _)| *cursor);
        queued_cursor = queued.last().map(|(cursor, _)| *cursor);
        let preferred = gate.preferred();
        let ready_runs: std::collections::BTreeSet<RunId> =
            gate.snapshot().into_iter().map(|i| i.run_id).collect();
        let batch = delivery_batch(
            preferred
                .into_iter()
                .chain(live.into_iter().chain(queued).map(|(_, task)| task)),
            &ready_runs,
        );
        let pass = Pass {
            coordinator: &coordinator,
            capture: &capture,
            worker: &worker,
            worker_id: &worker_id,
            gate: &gate,
            failures: &failures,
            chains: &chains,
            failed: std::sync::atomic::AtomicBool::new(false),
        };
        let (pass_ref, stop_ref) = (&pass, &input_stop);
        let steps = crate::concurrency::bounded(
            DELIVERIES,
            batch.into_iter().map(|group| async move {
                for task in group {
                    if matches!(
                        deliver_one(pass_ref, stop_ref.clone(), task).await?,
                        Step::Stop
                    ) {
                        return Ok::<Step, anyhow::Error>(Step::Stop);
                    }
                }
                Ok(Step::Next)
            }),
        )
        .await;
        for step in steps {
            if matches!(step?, Step::Stop) {
                return Ok(());
            }
        }
        let failed = pass.failed.load(std::sync::atomic::Ordering::Relaxed);
        if failed {
            delay = backoff;
            backoff = (backoff * 2).min(FALLBACK);
        } else {
            backoff = RETRY;
        }
        if more {
            delay = delay.min(RETRY);
        }
        // A run waiting out its failures is tried again when its wait ends.
        let next_due = failures
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .next_due(crate::platform::monotonic_ms());
        if let Some(due) = next_due {
            delay = delay.min(due);
        }
    }
}

/// The runs of a pass, grouped by source. Runs whose input is already ready
/// (`ready`) are not new deliveries and do not count against the bound of 64
/// ready inputs; the new ones stop at the bound.
fn delivery_batch(
    tasks: impl IntoIterator<Item = crate::storage::QueuedTask>,
    ready: &std::collections::BTreeSet<RunId>,
) -> Vec<Vec<crate::storage::QueuedTask>> {
    let mut discovered = std::collections::BTreeSet::new();
    let mut batch: Vec<Vec<crate::storage::QueuedTask>> = Vec::new();
    let mut taken = 0;
    for task in tasks {
        if !discovered.insert(task.run_id.clone()) {
            continue;
        }
        if !ready.contains(&task.run_id) {
            if taken + ready.len() >= 64 {
                break;
            }
            taken += 1;
        }
        // Runs of one source go one after the other: the second finds
        // the first one's files on the worker instead of sending them
        // again beside it.
        match batch
            .iter_mut()
            .find(|group| group[0].source_id == task.source_id)
        {
            Some(group) => group.push(task),
            None => batch.push(vec![task]),
        }
    }
    batch
}

/// What one delivery leaves to the pass: go on with the others, or the
/// resident is stopping.
enum Step {
    Next,
    Stop,
}

/// The state the deliveries of one pass share. They run side by side (see
/// `DELIVERIES`); each takes the locks only for a moment, never across an
/// await.
struct Pass<'a> {
    coordinator: &'a Arc<Coordinator>,
    capture: &'a Arc<CapturedInputs>,
    worker: &'a crate::protocol::Client,
    worker_id: &'a WorkerId,
    gate: &'a Arc<InputGate>,
    failures: &'a std::sync::Mutex<Failures>,
    chains: &'a std::sync::Mutex<TransferChains>,
    /// Some delivery of the pass failed: the next pass waits out a backoff.
    failed: std::sync::atomic::AtomicBool,
}
impl Pass<'_> {
    fn failures(&self) -> std::sync::MutexGuard<'_, Failures> {
        self.failures.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn chains(&self) -> std::sync::MutexGuard<'_, TransferChains> {
        self.chains.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Bring the input of one run to the worker, and tell the gate (the body of a
/// pass of [`sources`], for one task).
async fn deliver_one(
    pass: &Pass<'_>,
    mut input_stop: watch::Receiver<bool>,
    task: crate::storage::QueuedTask,
) -> anyhow::Result<Step> {
    let (coordinator, capture, worker, worker_id, gate) = (
        pass.coordinator.clone(),
        pass.capture.clone(),
        pass.worker.clone(),
        pass.worker_id.clone(),
        pass.gate.clone(),
    );
    if gate.snapshot().len() >= 64 {
        return Ok(Step::Next);
    }
    let Some(source) = task.source_id else {
        return Ok(Step::Next);
    };
    let Ok(spec) = <TaskSpec as serde::Deserialize>::deserialize(&task.spec) else {
        return Ok(Step::Next);
    };
    let generation = gate.generation();
    let input = crate::coordinator::ReadyInput {
        run_id: task.run_id,
        source_id: source.clone(),
        manifest_digest: spec.manifest_digest.clone(),
    };
    if gate.snapshot().contains(&input) {
        return Ok(Step::Next);
    }
    // Its last tries failed and its wait is not over: whatever woke
    // the loop, it is not tried yet, so a placement does not wait
    // for it here.
    if !pass
        .failures()
        .due(&input.run_id, crate::platform::monotonic_ms())
    {
        gate.fail_preference(&input.run_id);
        return Ok(Step::Next);
    }
    // Under way until this try ends, whichever way: a placement may
    // wait a while for it (see InputGate::delivering).
    let _delivering = gate.delivering(generation, &input.run_id);
    // The lock file and the store's database are read off the async
    // runtime, as one blocking job.
    let ci = crate::source::classify::ci_id_of(&input.source_id);
    let classified = ci.is_some();
    let (checking, run) = (capture.clone(), input.run_id.clone());
    let checked = tokio::task::spawn_blocking(move || {
        let guard = match checking.sources.mutation_guard() {
            Ok(guard) => guard,
            Err(error) => return Err(Unready::Busy(format!("{error:#}"))),
        };
        if let Err(error) = guard.ensure_run_available(&run) {
            return Err(Unready::Run(format!("{error:#}")));
        }
        if let Some(ci) = &ci {
            if let Err(error) = guard.ensure_source_available(ci) {
                return Err(Unready::Source(format!("{error:#}")));
            }
        }
        Ok(guard)
    })
    .await?;
    let source_guard = match checked {
        Ok(guard) => Arc::new(guard),
        Err(unready) => {
            let why = match unready {
                Unready::Busy(error) => format!("the source store is busy: {error}"),
                Unready::Run(error) => {
                    gate.fail_preference(&input.run_id);
                    format!("the source of the run is not available: {error}")
                }
                Unready::Source(error) => {
                    format!("the source is not available: {error}")
                }
            };
            pass.failed
                .store(true, std::sync::atomic::Ordering::Relaxed);
            undelivered_in(
                &coordinator,
                &worker_id,
                pass.failures,
                &input,
                &why,
                crate::platform::monotonic_ms(),
            )
            .await;
            return Ok(Step::Next);
        }
    };
    if !classified {
        return Ok(Step::Next);
    }
    // Verify first so legacy submissions with preseeded worker inputs
    // recover after restart without requiring a parent capture manifest.
    let answer = super::super::forward::verify(&worker, &source, &mut input_stop).await;
    let verified = answer.as_ref().is_ok_and(|v| v.ready);
    // The transfer does not ask again what the worker just answered;
    // a question that failed is asked again there.
    let unready = answer.is_ok_and(|v| !v.ready);
    // The nested forwarding cancellation wait may have consumed the
    // watch change; observe its current value before any further IO.
    if *input_stop.borrow() {
        return Ok(Step::Stop);
    }
    let mut transfer_attempt: Option<crate::service::forward::Attempt> = None;
    let mut transfer_wait_ms = 0;
    let mut source_ms = 0;
    let mut phases = crate::service::forward::PhaseTimes::default();
    let mut plan_ms = 0;
    let query = crate::scheduler::measured::CostQuery::task(
        &task.spec,
        Some(source.as_str()),
        gate.cost_transport(),
    );
    let chain_key = (query.transport.clone(), query.transfer_binding.clone());
    // Why this try did not deliver; `None` when it was only cut at
    // the cap (the next one resumes it) or when it delivered.
    let mut reason: Option<String> = None;
    let delivered = if verified && !spec.has_secret_bundle {
        true
    } else {
        let captured = capture.clone();
        let expected = input.clone();
        let secrets = spec.has_secret_bundle;
        let retained = source_guard.clone();
        let validation = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let _source = retained;
            let id = crate::source::classify::ci_id_of(&expected.source_id)
                .ok_or_else(|| anyhow::anyhow!("invalid source"))?;
            anyhow::ensure!(
                captured.sources.source_of_run(&expected.run_id)?.as_deref() == Some(&id),
                "run source binding mismatch"
            );
            let manifest = captured
                .sources
                .manifest(&id)?
                .ok_or_else(|| anyhow::anyhow!("source unavailable"))?;
            crate::source::store::verify_manifest(&manifest)?;
            let digest = Digest::parse(&manifest.manifest_digest)
                .or_else(|_| Digest::parse(&format!("sha256:{}", manifest.manifest_digest)))?;
            anyhow::ensure!(
                digest == expected.manifest_digest
                    && (spec.in_place || secrets != manifest.secret_files.is_empty()),
                "source digest mismatch"
            );
            if !spec.in_place {
                captured.vault.load(
                    &expected.run_id,
                    &manifest.secret_files,
                    &captured.current_key()?,
                )?;
            }
            Ok(())
        });
        let valid = tokio::select! { _=input_stop.changed()=>return Ok(Step::Stop), result=validation=>result? };
        if let Err(error) = &valid {
            gate.fail_preference(&input.run_id);
            pass.failed
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let why = format!("the source cannot be sent: {error:#}");
            undelivered_in(
                &coordinator,
                &worker_id,
                pass.failures,
                &input,
                &why,
                crate::platform::monotonic_ms(),
            )
            .await;
            return Ok(Step::Next);
        }
        if verified {
            true
        } else {
            let waiting = std::time::Instant::now();
            // (shared: the deliveries to other workers go on meanwhile;
            // only a retry holds it alone)
            let transfer = tokio::select! { _=input_stop.changed()=>return Ok(Step::Stop), guard=capture.transfer.clone().read_owned()=>super::super::forward::Local::Shared(guard) };
            let exports = capture.exports.clone();
            transfer_wait_ms = waiting.elapsed().as_millis() as u64;
            let store = capture.sources.clone();
            let env = capture.env.clone();
            let epoch = coordinator.epoch();
            let client = worker.clone();
            let (cancel, stopped) = watch::channel(false);
            // This detached job owns only captured IO and its lease. Shutdown
            // releases resident ownership while blocking exporter cleanup drains.
            let forwarding = std::time::Instant::now();
            let mut job = tokio::spawn(async move {
                super::super::forward::source_timed(
                    &client, epoch, store, &source, env, stopped, transfer, exports, unready,
                )
                .await
            });
            let mut capped = false;
            let attempt = tokio::select! {
                _=input_stop.changed()=> { let _=cancel.send(true); return Ok(Step::Stop); },
                _ = tokio::time::sleep(Duration::from_secs(30)) => { capped = true; let _=cancel.send(true); tokio::select! { _=input_stop.changed()=>return Ok(Step::Stop), result=job=>result? } },
                result=&mut job=>result?,
            };
            match (&attempt.outcome, capped) {
                (Err(error), false) => reason = Some(format!("{error:#}")),
                (Err(_), true) => eprintln!(
                    "source delivery to worker {worker_id} for run {} was cut at 30s; the next try resumes it",
                    input.run_id
                ),
                (Ok(_), _) => {}
            }
            let delivered = attempt.outcome.is_ok();
            phases = attempt.phases;
            if delivered {
                transfer_attempt = Some(attempt);
            } else {
                // Uploaded files stay on the worker, so the next
                // attempt resumes: its time adds to this one's.
                pass.chains()
                    .interrupted(&chain_key, &attempt, crate::platform::monotonic_ms());
            }
            source_ms = forwarding.elapsed().as_millis() as u64;
            delivered
        }
    };
    // The frozen plan of a CI run goes with its source, before a task
    // of the run can be placed here. A worker that does not take CI
    // tasks is sent none (and is given no task of the run).
    let delivered = delivered
        && match spec.ci.as_ref().filter(|_| gate.ci_task()) {
            None => true,
            Some(ci) => {
                let forwarding = std::time::Instant::now();
                let sent = super::super::forward::plan(
                    &worker,
                    coordinator.epoch(),
                    &capture.parent_state,
                    &input.source_id,
                    &ci.task.plan_digest,
                );
                let sent = tokio::select! { _=input_stop.changed()=>return Ok(Step::Stop), sent=sent=>sent };
                plan_ms = forwarding.elapsed().as_millis() as u64;
                if let Err(fault) = &sent {
                    plan_undelivered(
                        &coordinator,
                        &gate,
                        &worker_id,
                        generation,
                        &input.run_id,
                        fault,
                    )
                    .await;
                    reason = Some(plan_fault_reason(fault));
                }
                sent.is_ok()
            }
        };
    if !delivered {
        pass.failed
            .store(true, std::sync::atomic::Ordering::Relaxed);
        gate.fail_preference(&input.run_id);
        if let Some(attempt) = &transfer_attempt {
            // The source arrived but the plan did not: the next try finds
            // the source ready, and this attempt is part of its cost.
            pass.chains()
                .interrupted(&chain_key, attempt, crate::platform::monotonic_ms());
        }
        if let Some(why) = &reason {
            undelivered_in(
                &coordinator,
                &worker_id,
                pass.failures,
                &input,
                why,
                crate::platform::monotonic_ms(),
            )
            .await;
        }
    } else if let Some(count) = {
        let count = pass.failures().delivered(&input.run_id);
        count
    } {
        eprintln!(
            "source delivery to worker {worker_id} for run {} reached it after {count} failures in a row",
            input.run_id
        );
    }
    if delivered
        && !*input_stop.borrow()
        && gate.publish_verified(generation, input.clone())
        && query.transport == gate.cost_transport()
    {
        let chain = pass.chains().take(&chain_key);
        let span = transfer_span(
            chain,
            transfer_attempt
                .as_ref()
                .map(|a| (a.started, a.measurable, a.skewed)),
            crate::platform::monotonic_ms(),
        );
        if let Some((started, duration)) = span {
            if let Some(sample) = crate::scheduler::measured::Sample::verified(
                &worker_id,
                &query,
                crate::scheduler::measured::Phase::Transfer,
                format!(
                    "transfer:{}:{}:{}:{}",
                    input.run_id, generation, input.manifest_digest, started
                ),
                started,
                duration,
            ) {
                coordinator.scheduler().model().record(sample);
            }
        }
        // Unlike the scheduler's reusable estimate, the run's own
        // timing includes large and cached sources. Keep trial state read-only.
        if spec.ci.is_some() && gate.ci_task() && !coordinator.in_trial() {
            let owner = coordinator.clone();
            let run = input.run_id.clone();
            let timing = serde_json::json!({
                "worker": worker_id, "source_was_ready": verified,
                "transfer_wait_ms": transfer_wait_ms,
                "source_ms": source_ms, "plan_ms": plan_ms,
                "source_phases_ms": phases,
            });
            let written = tokio::task::spawn_blocking(move || {
                owner.store().append_event(
                    Some(&run),
                    None,
                    "ci_input_delivered",
                    &timing,
                    wall_ms(),
                )
            })
            .await;
            if let Some(line) = event_write_failure("ci_input_delivered", &written) {
                eprintln!("{line}");
            }
        }
    }
    Ok(Step::Next)
}

/// Delivery time already spent on one source by attempts that did not finish
/// (cut at the 30 s cap, or failed). The files they uploaded stay on the worker,
/// so the attempt that completes is only the rest of the same transfer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Chain {
    spent_ms: u64,
    /// Some attempt was unlike a transfer from nothing (a bundle on commits the
    /// worker had): the sum is no cost of the source and is not measured.
    skewed: bool,
}
type ChainKey = (
    Option<crate::scheduler::measured::Transport>,
    Option<String>,
);

/// Unfinished attempts per (transport identity, source binding) of one
/// connection. At most `MAX` sources are followed; a new transport identity
/// (agent restart, reboot) starts over.
#[derive(Default)]
struct TransferChains {
    transport: Option<crate::scheduler::measured::Transport>,
    chains: std::collections::BTreeMap<Option<String>, Chain>,
}
impl TransferChains {
    const MAX: usize = 16;
    fn follow(&mut self, key: &ChainKey) {
        if self.transport != key.0 {
            self.chains.clear();
            self.transport = key.0.clone();
        }
    }
    /// An attempt ended without delivering the source, `now` (monotonic ms).
    fn interrupted(
        &mut self,
        key: &ChainKey,
        attempt: &crate::service::forward::Attempt,
        now: u64,
    ) {
        self.follow(key);
        let (Some(_), Some(started)) = (key.1.as_ref(), attempt.started) else {
            return;
        };
        if !self.chains.contains_key(&key.1) && self.chains.len() >= Self::MAX {
            self.chains.clear();
        }
        let chain = self.chains.entry(key.1.clone()).or_default();
        chain.spent_ms = chain.spent_ms.saturating_add(now.saturating_sub(started));
        chain.skewed |= attempt.skewed;
    }
    /// The source is on the worker: what was spent before this last attempt.
    fn take(&mut self, key: &ChainKey) -> Option<Chain> {
        self.follow(key);
        self.chains.remove(&key.1)
    }
}

/// The `(started, duration)` of the transfer sample of a delivery that just
/// completed at `now`, or `None` when it measures nothing. `last` is the
/// completing attempt as `(started, measurable, skewed)`; `None` when the
/// worker already had the source at the check before it.
///
/// The duration of one attempt runs from after the transfer leases to its
/// verified end, without the wait for them. A delivery that took several
/// attempts is the sum of those, without the pauses between them; its origin
/// is `now - sum` so that the sample stays inside the clock.
fn transfer_span(
    chain: Option<Chain>,
    last: Option<(Option<u64>, bool, bool)>,
    now: u64,
) -> Option<(u64, u64)> {
    match chain.filter(|chain| chain.spent_ms > 0) {
        None => {
            let (Some(started), true, _) = last? else {
                return None;
            };
            Some((started, now.checked_sub(started)?))
        }
        Some(chain) => {
            let (started, _, skewed) = last.unwrap_or((None, true, false));
            if chain.skewed || skewed {
                return None;
            }
            let last_ms = started.map_or(0, |started| now.saturating_sub(started));
            let total = chain.spent_ms.saturating_add(last_ms);
            Some((now.checked_sub(total)?, total))
        }
    }
}

/// The line for an event of `kind` that was not written: the store refused
/// it, or the task that wrote it did not finish. `None` when it was written.
fn event_write_failure<T, E: std::fmt::Display>(
    kind: &str,
    written: &Result<Result<T, E>, tokio::task::JoinError>,
) -> Option<String> {
    match written {
        Ok(Ok(_)) => None,
        Ok(Err(error)) => Some(format!("event {kind} not written: {error}")),
        Err(error) => Some(format!("event {kind} task failed: {error}")),
    }
}

/// Failures in a row of the input of each run to reach this worker (a run
/// has one source, so this is per source and worker). A run that failed is
/// not tried again before its wait is over, whatever wakes the loop (a
/// commit of any run, a change of the gate): the wait starts at `RETRY` and
/// doubles up to `RETRY_CAP`, and the first delivery that arrives ends the
/// streak. An attempt cut at the 30 s cap is no failure: the next one resumes
/// it. At most `MAX` runs are followed; one more drops the run whose last
/// failure is the oldest.
#[derive(Debug, Default)]
struct Failures {
    runs: std::collections::BTreeMap<RunId, Streak>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Streak {
    count: u32,
    /// When the first failure of the streak was (monotonic ms).
    since: u64,
    /// The count the run was last told at; 0 when it was not.
    told: u32,
    /// When the last failure was, and when the run may be tried again
    /// (monotonic ms).
    failed_at: u64,
    due: u64,
}
/// One failure as counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Failure {
    /// Failures in a row, this one included.
    count: u32,
    /// How long until the run is tried again.
    wait: Duration,
    /// The run is told now (see [`tell`]).
    tell: bool,
}
impl Failures {
    const MAX: usize = 64;
    /// Whether `run` may be tried at `now`.
    fn due(&self, run: &RunId, now: u64) -> bool {
        self.runs.get(run).is_none_or(|streak| streak.due <= now)
    }
    /// A try of `run` failed at `now`.
    fn failed(&mut self, run: &RunId, now: u64) -> Failure {
        if !self.runs.contains_key(run) && self.runs.len() >= Self::MAX {
            let oldest = self
                .runs
                .iter()
                .min_by_key(|(_, streak)| streak.failed_at)
                .map(|(run, _)| run.clone());
            if let Some(oldest) = oldest {
                self.runs.remove(&oldest);
            }
        }
        let streak = self.runs.entry(run.clone()).or_insert(Streak {
            count: 0,
            since: now,
            told: 0,
            failed_at: now,
            due: now,
        });
        streak.count = streak.count.saturating_add(1);
        let wait = retry_wait(streak.count);
        streak.failed_at = now;
        streak.due = now.saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX));
        let tell = tell(streak.count, streak.told, now.saturating_sub(streak.since));
        if tell {
            streak.told = streak.count;
        }
        Failure {
            count: streak.count,
            wait,
            tell,
        }
    }
    /// The input of `run` reached the worker: how many tries in a row had
    /// failed before, when any had.
    fn delivered(&mut self, run: &RunId) -> Option<u32> {
        self.runs.remove(run).map(|streak| streak.count)
    }
    /// How long until the first wait that is not over yet ends. A wait that is
    /// over is not counted: its run is tried when a pass finds it, and a run
    /// that is gone must not keep the loop awake.
    fn next_due(&self, now: u64) -> Option<Duration> {
        self.runs
            .values()
            .filter(|streak| streak.due > now)
            .map(|streak| Duration::from_millis(streak.due - now))
            .min()
    }
}

/// The wait after `count` failures in a row: `RETRY`, doubled for each
/// failure after the first, never longer than `RETRY_CAP`.
fn retry_wait(count: u32) -> Duration {
    let doublings = count.saturating_sub(1).min(16);
    RETRY.saturating_mul(1 << doublings).min(RETRY_CAP)
}

/// Whether the run is told at the `count`th failure in a row, `lasted_ms`
/// after the first, when it was last told at the count `told` (0: not yet):
/// the first time once `TELL_AFTER` tries failed over `TELL_LASTED`, then
/// each time the count has doubled since, so that a source that never
/// arrives writes a few events, not one per try.
fn tell(count: u32, told: u32, lasted_ms: u64) -> bool {
    if told == 0 {
        count >= TELL_AFTER && u128::from(lasted_ms) >= TELL_LASTED.as_millis()
    } else {
        count >= told.saturating_mul(2)
    }
}

/// `reason` on one line of at most `REASON_MAX` characters.
fn one_line(reason: &str) -> String {
    let flat: String = reason
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let flat = flat.trim();
    match flat.char_indices().nth(REASON_MAX) {
        Some((end, _)) => format!("{}...", &flat[..end]),
        None => flat.to_string(),
    }
}

/// What a frozen plan that was not sent says, as the reason of the failure.
fn plan_fault_reason(fault: &super::super::forward::PlanFault) -> String {
    use super::super::forward::PlanFault;
    match fault {
        PlanFault::Unrunnable(why) => format!("the plan of the run cannot be sent: {why}"),
        PlanFault::Refused(why) => format!("the worker refused the plan of the run: {why}"),
        PlanFault::Retry(why) => format!("the plan of the run was not sent: {why}"),
    }
}

/// The line `resident.log` gets for each failure.
fn failure_line(
    worker_id: &WorkerId,
    input: &crate::coordinator::ReadyInput,
    failure: Failure,
    reason: &str,
) -> String {
    format!(
        "source delivery to worker {worker_id} failed for run {} (source {}): {} in a row, next try in {:.1}s: {reason}",
        input.run_id,
        input.source_id,
        failure.count,
        failure.wait.as_secs_f64()
    )
}

/// What the run is told when its input keeps failing to reach a worker.
pub(crate) fn delivery_failed_event(
    worker_id: &WorkerId,
    source: &crate::ids::SourceId,
    failures: u32,
    reason: &str,
) -> serde_json::Value {
    serde_json::json!({
        "worker": worker_id.to_string(),
        "source": source.to_string(),
        "failures": failures,
        "reason": reason,
    })
}

/// The input of `input.run_id` did not reach this worker, for `reason`:
/// counted in `failures`, said in the resident's log (`resident.log`) each
/// time, and told to the run as the event `source_delivery_failed` when
/// [`tell`] says so. Not told on trial (§24.8), like the other events of the
/// delivery; an event that is not written is said in the log.
/// The input of `input.run_id` did not reach this worker, for `reason`:
/// counted in `failures`, said in the resident's log (`resident.log`) each
/// time, and told to the run as the event `source_delivery_failed` when
/// [`tell`] says so. Not told on trial (§24.8), like the other events of the
/// delivery; an event that is not written is said in the log.
async fn undelivered_in(
    coordinator: &Arc<Coordinator>,
    worker_id: &WorkerId,
    failures: &std::sync::Mutex<Failures>,
    input: &crate::coordinator::ReadyInput,
    reason: &str,
    now: u64,
) {
    let failure = failures
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .failed(&input.run_id, now);
    announce(coordinator, worker_id, input, failure, reason).await;
}

async fn announce(
    coordinator: &Arc<Coordinator>,
    worker_id: &WorkerId,
    input: &crate::coordinator::ReadyInput,
    failure: Failure,
    reason: &str,
) {
    let reason = one_line(reason);
    eprintln!("{}", failure_line(worker_id, input, failure, &reason));
    if !failure.tell || coordinator.in_trial() {
        return;
    }
    let payload = delivery_failed_event(worker_id, &input.source_id, failure.count, &reason);
    let (owner, run) = (coordinator.clone(), input.run_id.clone());
    let written = tokio::task::spawn_blocking(move || {
        owner
            .store()
            .append_event(Some(&run), None, DELIVERY_FAILED_EVENT, &payload, wall_ms())
    })
    .await;
    if let Some(line) = event_write_failure(DELIVERY_FAILED_EVENT, &written) {
        eprintln!("{line}");
    }
}

/// The frozen plan of `run` did not reach this worker. A worker that does
/// not take it is left out of the placement of the run by name (the gate
/// keeps why, the run gets the event `ci_plan_refused` once per connection
/// and reason); the delivery is tried again, and the refusal is over when it
/// arrives. A plan the parent itself does not have ends the tasks of the run
/// that were not placed yet (`ci_task_unrunnable`). Anything else is only
/// tried again. Best effort: what cannot be recorded now is recorded at the
/// next try.
async fn plan_undelivered(
    coordinator: &Arc<Coordinator>,
    gate: &InputGate,
    worker_id: &WorkerId,
    generation: u64,
    run: &RunId,
    fault: &super::super::forward::PlanFault,
) {
    use super::super::forward::PlanFault;
    // On trial nothing is recorded (§24.8): a run ended now would come back
    // unended with a rollback. The delivery is tried again after the trial,
    // and the refusal or the end is recorded then.
    if coordinator.in_trial() {
        return;
    }
    let (owner, run) = (coordinator.clone(), run.clone());
    match fault {
        PlanFault::Retry(_) => {}
        PlanFault::Unrunnable(why) => {
            let why = why.clone();
            let _ = tokio::task::spawn_blocking(move || {
                crate::ci::advance::fail_run(owner.store(), &run, &why, wall_ms())
            })
            .await;
        }
        PlanFault::Refused(why) => {
            if gate.refuse_input(generation, &run, why) {
                let payload = plan_refused_event(worker_id, why);
                let _ = tokio::task::spawn_blocking(move || {
                    owner.store().append_event(
                        Some(&run),
                        None,
                        "ci_plan_refused",
                        &payload,
                        wall_ms(),
                    )
                })
                .await;
            }
        }
    }
}

/// What the run is told when a worker does not take its frozen plan.
pub(super) fn plan_refused_event(worker_id: &WorkerId, why: &str) -> serde_json::Value {
    serde_json::json!({ "worker": worker_id.to_string(), "reason": why })
}

pub(super) async fn secrets(
    coordinator: Arc<Coordinator>,
    captured: Arc<CapturedInputs>,
    worker_client: crate::protocol::Client,
    worker_id: WorkerId,
    gate: Arc<InputGate>,
    mut secret_stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut commits = coordinator.store().subscribe_work_changes();
    let mut gate_changes = gate.subscribe();
    let mut backoff = RETRY;
    let mut delay = Duration::ZERO;
    let mut sent = std::collections::BTreeSet::<(u64, AttemptId, Generation)>::new();
    let mut next = None;
    loop {
        tokio::select! {
            _ = secret_stop.changed() => return Ok(()),
            _ = commits.changed() => {},
            _ = gate_changes.changed() => {},
            _ = tokio::time::sleep(delay) => {},
        }
        commits.borrow_and_update();
        gate_changes.borrow_and_update();
        delay = FALLBACK;
        let mut failed = false;
        let owner = coordinator.clone();
        let worker = worker_id.clone();
        let cached: Vec<_> = sent.iter().map(|(_, attempt, _)| attempt.clone()).collect();
        let (attempts, active) =
            tokio::task::spawn_blocking(move || -> crate::storage::Result<_> {
                Ok((
                    owner.store().live_attempt_page(&worker, next, 16)?,
                    owner.store().live_attempt_subset(&worker, &cached)?,
                ))
            })
            .await??;
        let more = attempts.len() >= 16;
        next = attempts.last().map(|(cursor, _)| *cursor);
        let generation = gate.generation();
        sent.retain(|(session, attempt, _)| *session == generation && active.contains(attempt));
        for (_, attempt) in attempts {
            let Some(placement) = attempt.placement else {
                continue;
            };
            let payload: crate::wire::AttemptPayload =
                serde_json::from_value(placement.demand["payload"].clone())?;
            let key = (
                gate.generation(),
                attempt.record.attempt_id.clone(),
                attempt.record.generation,
            );
            if !payload.has_secret_bundle || sent.contains(&key) {
                continue;
            }
            let capture = captured.clone();
            let run = payload.run_id.clone();
            let source = payload.source_id.clone();
            let loading = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                let mutation = capture.sources.mutation_guard()?;
                let id = crate::source::classify::ci_id_of(&source)
                    .ok_or_else(|| anyhow::anyhow!("invalid source"))?;
                anyhow::ensure!(
                    capture.sources.source_of_run(&run)?.as_deref() == Some(&id),
                    "run source binding mismatch"
                );
                let manifest = capture
                    .sources
                    .manifest(&id)?
                    .ok_or_else(|| anyhow::anyhow!("input source unavailable"))?;
                Ok((
                    capture
                        .vault
                        .load(&run, &manifest.secret_files, &capture.current_key()?)?,
                    mutation,
                ))
            });
            let bundle =
                tokio::select! { _=secret_stop.changed()=>return Ok(()), bundle=loading=>bundle? };
            // Missing/tampered bundles never become an empty bundle. The worker's
            // secret gate eventually reports SECRET_UNAVAILABLE without running.
            let Ok((bundle, _source)) = bundle else {
                failed = true;
                continue;
            };
            let delivered = tokio::select! {
                _ = secret_stop.changed() => return Ok(()),
                result = crate::secrets::send::send_bundle(&worker_client, &bundle,
                    coordinator.epoch(), &attempt.record.attempt_id, attempt.record.generation, IO_TIMEOUT) => result.is_ok(),
            };
            if delivered {
                if sent.len() >= 64 {
                    sent.clear();
                }
                sent.insert(key);
            } else {
                failed = true;
            }
        }
        if failed {
            delay = backoff;
            backoff = (backoff * 2).min(FALLBACK);
        } else {
            backoff = RETRY;
        }
        if more {
            delay = delay.min(RETRY);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_lost_event_write_is_reported_and_a_written_one_is_not() {
        let ok: Result<Result<(), String>, _> = tokio::spawn(async { Ok(()) }).await;
        assert_eq!(event_write_failure("ci_input_delivered", &ok), None);
        let refused: Result<Result<(), String>, _> =
            tokio::spawn(async { Err("disk full".to_owned()) }).await;
        assert_eq!(
            event_write_failure("ci_input_delivered", &refused).unwrap(),
            "event ci_input_delivered not written: disk full"
        );
        let lost: Result<Result<(), String>, _> = tokio::spawn(async { panic!("boom") }).await;
        assert!(event_write_failure("ci_input_delivered", &lost)
            .unwrap()
            .starts_with("event ci_input_delivered task failed: "));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_plan_not_delivered_on_trial_records_nothing_until_the_trial_is_over() {
        use super::super::super::forward::PlanFault;
        let root = crate::test_tmp::tempdir().unwrap();
        let config = crate::config::resolve(&crate::config::Inputs {
            overlay: &crate::config::Overlay::default(),
            project: None,
            legacy: None,
            user: None,
        })
        .unwrap();
        let store = crate::storage::CoordinatorStore::open(&root.path().join("parent"), 1).unwrap();
        let owner = Arc::new(
            config
                .runtime_settings()
                .unwrap()
                .start_coordinator(store, Arc::new(crate::scheduler::UnknownCosts))
                .unwrap(),
        );
        let marker = crate::worker::control::trial_path(root.path());
        owner.set_trial_marker(marker.clone());
        crate::worker::control::begin_trial(root.path()).unwrap();
        let run = RunId::generate();
        owner
            .store()
            .create_run(&run, None, None, &serde_json::json!({}), 1)
            .unwrap();
        let gate = InputGate::default();
        let worker = WorkerId::parse("w-a").unwrap();
        let refused = || {
            owner
                .store()
                .events_after(0, 100)
                .unwrap()
                .into_iter()
                .filter(|e| e.kind == "ci_plan_refused")
                .count()
        };
        for fault in [
            PlanFault::Unrunnable("gone".into()),
            PlanFault::Refused("full".into()),
        ] {
            plan_undelivered(&owner, &gate, &worker, gate.generation(), &run, &fault).await;
        }
        // Nothing was recorded: the path returns before the end of the run
        // and before the refusal.
        assert_eq!(refused(), 0);
        assert!(gate.input_refusals().is_empty());
        // After the commit the delivery that is tried again records it.
        crate::worker::control::end_trial(root.path()).unwrap();
        plan_undelivered(
            &owner,
            &gate,
            &worker,
            gate.generation(),
            &run,
            &PlanFault::Refused("full".into()),
        )
        .await;
        assert_eq!(refused(), 1);
        assert_eq!(gate.input_refusals().len(), 1);
    }

    #[test]
    fn a_run_that_keeps_failing_waits_longer_each_time_up_to_the_cap() {
        let waits: Vec<u64> = (1..=11)
            .map(|count| retry_wait(count).as_millis() as u64)
            .collect();
        assert_eq!(
            waits,
            [100, 200, 400, 800, 1_600, 3_200, 6_400, 12_800, 25_600, 30_000, 30_000]
        );
        assert_eq!(retry_wait(u32::MAX), RETRY_CAP);
    }

    #[test]
    fn a_failed_run_is_not_tried_before_its_wait_ends_and_a_delivery_ends_the_streak() {
        let mut failures = Failures::default();
        let run = RunId::generate();
        assert!(failures.due(&run, 0));
        assert_eq!(failures.next_due(0), None);
        let mut now = 1_000;
        for count in 1..=5 {
            let failure = failures.failed(&run, now);
            assert_eq!(failure.count, count);
            assert_eq!(failure.wait, retry_wait(count));
            let wait = failure.wait.as_millis() as u64;
            assert!(!failures.due(&run, now + wait - 1));
            assert!(failures.due(&run, now + wait));
            assert_eq!(failures.next_due(now), Some(failure.wait));
            // A wait that is over keeps nothing awake.
            assert_eq!(failures.next_due(now + wait), None);
            now += wait;
        }
        assert_eq!(failures.delivered(&run), Some(5));
        assert!(failures.due(&run, now));
        assert_eq!(failures.delivered(&run), None);
        // Counted from the start again.
        assert_eq!(failures.failed(&run, now).count, 1);
        assert_eq!(failures.failed(&run, now).wait, RETRY * 2);
    }

    #[test]
    fn the_run_is_told_once_failures_last_and_again_each_time_the_count_doubles() {
        let lasted = TELL_LASTED.as_millis() as u64;
        // Not before three failures, nor before they lasted.
        assert!(!tell(2, 0, lasted));
        assert!(!tell(3, 0, lasted - 1));
        assert!(tell(3, 0, lasted));
        assert!(tell(8, 0, lasted));
        // Told at 8: again at 16, not before.
        assert!(!tell(15, 8, u64::MAX));
        assert!(tell(16, 8, 0));

        // On the schedule of the waits: a store busy for a few seconds is
        // not told; failures that last are, at the eighth (12.7 s in), then
        // at the sixteenth.
        let mut failures = Failures::default();
        let run = RunId::generate();
        let mut now = 0;
        let mut told = Vec::new();
        for _ in 0..16 {
            let failure = failures.failed(&run, now);
            if failure.tell {
                told.push((failure.count, now));
            }
            now += failure.wait.as_millis() as u64;
        }
        assert_eq!(
            told,
            [(8, 12_700), (16, 12_700 + 12_800 + 25_600 + 6 * 30_000)]
        );
        // A delivery ends the streak, and with it what was told.
        failures.delivered(&run);
        assert!(!failures.failed(&run, now).tell);
        assert_eq!(failures.runs[&run].told, 0);
    }

    #[test]
    fn the_followed_runs_are_bounded_and_the_oldest_failure_goes_first() {
        let mut failures = Failures::default();
        let runs: Vec<RunId> = (0..=Failures::MAX).map(|_| RunId::generate()).collect();
        for (at, run) in runs.iter().enumerate() {
            failures.failed(run, at as u64);
        }
        assert_eq!(failures.runs.len(), Failures::MAX);
        assert!(!failures.runs.contains_key(&runs[0]));
        assert!(failures.runs.contains_key(&runs[Failures::MAX]));
        // One already followed is counted on, and drops nothing.
        failures.failed(&runs[1], 1_000);
        assert_eq!(failures.runs.len(), Failures::MAX);
        assert_eq!(failures.runs[&runs[1]].count, 2);
    }

    #[test]
    fn a_reason_is_logged_on_one_bounded_line() {
        assert_eq!(one_line("  bad\nthing\t "), "bad thing");
        let long = "x".repeat(REASON_MAX + 10);
        let cut = one_line(&long);
        assert_eq!(cut.chars().count(), REASON_MAX + 3);
        assert!(cut.ends_with("..."));
        assert_eq!(one_line(&"é".repeat(REASON_MAX)), "é".repeat(REASON_MAX));
        let input = crate::coordinator::ReadyInput {
            run_id: RunId::generate(),
            source_id: crate::ids::SourceId::generate(),
            manifest_digest: Digest::parse(&format!("sha256:{}", "0".repeat(64))).unwrap(),
        };
        let failure = Failure {
            count: 3,
            wait: Duration::from_millis(400),
            tell: true,
        };
        let worker = WorkerId::parse("w-a").unwrap();
        assert_eq!(
            failure_line(&worker, &input, failure, "source bundle rebuild limit reached"),
            format!(
                "source delivery to worker w-a failed for run {} (source {}): 3 in a row, next try in 0.4s: source bundle rebuild limit reached",
                input.run_id, input.source_id
            )
        );
        assert_eq!(
            plan_fault_reason(&super::super::super::forward::PlanFault::Refused(
                "full".into()
            )),
            "the worker refused the plan of the run: full"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn repeated_failures_are_told_to_the_run_and_not_on_trial() {
        let root = crate::test_tmp::tempdir().unwrap();
        let config = crate::config::resolve(&crate::config::Inputs {
            overlay: &crate::config::Overlay::default(),
            project: None,
            legacy: None,
            user: None,
        })
        .unwrap();
        let store = crate::storage::CoordinatorStore::open(&root.path().join("parent"), 1).unwrap();
        let owner = Arc::new(
            config
                .runtime_settings()
                .unwrap()
                .start_coordinator(store, Arc::new(crate::scheduler::UnknownCosts))
                .unwrap(),
        );
        let run = RunId::generate();
        owner
            .store()
            .create_run(&run, None, None, &serde_json::json!({}), 1)
            .unwrap();
        let input = crate::coordinator::ReadyInput {
            run_id: run.clone(),
            source_id: crate::ids::SourceId::generate(),
            manifest_digest: Digest::parse(&format!("sha256:{}", "0".repeat(64))).unwrap(),
        };
        let worker = WorkerId::parse("w-a").unwrap();
        let told = || {
            owner
                .store()
                .run_events_after(&run, DELIVERY_FAILED_EVENT, 0, 100)
                .unwrap()
        };
        let lasted = TELL_LASTED.as_millis() as u64;
        let failures = std::sync::Mutex::new(Failures::default());
        // Three quick failures are only logged.
        for at in 0..3 {
            undelivered_in(&owner, &worker, &failures, &input, "limit\nreached", at).await;
        }
        assert!(told().is_empty());
        // Failures that last are told.
        undelivered_in(&owner, &worker, &failures, &input, "limit\nreached", lasted).await;
        let events = told();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].payload,
            delivery_failed_event(&worker, &input.source_id, 4, "limit reached")
        );
        assert_eq!(events[0].run_id.as_deref(), Some(run.as_str()));
        // A delivery ends the streak: failures that last again are told again.
        assert_eq!(failures.lock().unwrap().delivered(&run), Some(4));
        for at in [0, 1, lasted] {
            undelivered_in(&owner, &worker, &failures, &input, "again", at).await;
        }
        assert_eq!(told().len(), 2);
        // On trial the failure is counted but nothing is written.
        let marker = crate::worker::control::trial_path(root.path());
        owner.set_trial_marker(marker);
        crate::worker::control::begin_trial(root.path()).unwrap();
        failures.lock().unwrap().delivered(&run);
        for at in [0, 1, lasted] {
            undelivered_in(&owner, &worker, &failures, &input, "on trial", at).await;
        }
        assert_eq!(failures.lock().unwrap().runs[&run].count, 3);
        assert_eq!(told().len(), 2);
    }
}

#[cfg(test)]
mod batch_tests {
    use super::*;

    fn task() -> crate::storage::QueuedTask {
        crate::storage::QueuedTask {
            task_id: crate::ids::TaskId::generate(),
            run_id: RunId::generate(),
            source_id: Some(crate::ids::SourceId::generate()),
            spec: serde_json::Value::Null,
            created_at_ms: 0,
            queue_rowid: 0,
        }
    }

    #[test]
    fn runs_already_ready_do_not_use_up_the_bound_twice() {
        // 32 runs are ready and head the page; new runs after them are still
        // brought, up to the bound of 64 ready inputs.
        let tasks: Vec<_> = (0..100).map(|_| task()).collect();
        let ready: std::collections::BTreeSet<RunId> =
            tasks[..32].iter().map(|t| t.run_id.clone()).collect();
        let batch = delivery_batch(tasks.clone(), &ready);
        let new: usize = batch
            .iter()
            .flatten()
            .filter(|t| !ready.contains(&t.run_id))
            .count();
        assert_eq!(new, 32);
        assert_eq!(batch.iter().flatten().count(), 64);
        assert_eq!(
            batch.iter().flatten().next().unwrap().run_id,
            tasks[0].run_id
        );
    }

    #[test]
    fn nothing_new_is_taken_when_the_ready_ones_fill_the_bound() {
        let tasks: Vec<_> = (0..70).map(|_| task()).collect();
        let ready: std::collections::BTreeSet<RunId> =
            tasks[..64].iter().map(|t| t.run_id.clone()).collect();
        let batch = delivery_batch(tasks, &ready);
        assert_eq!(batch.iter().flatten().count(), 64);
    }

    #[test]
    fn a_run_seen_twice_and_runs_of_a_source_go_together() {
        let a = task();
        let mut b = task();
        b.source_id = a.source_id.clone();
        let batch = delivery_batch(
            [a.clone(), b.clone(), a.clone()],
            &std::collections::BTreeSet::new(),
        );
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].len(), 2);
    }
}

#[cfg(test)]
mod transfer_span_tests {
    use super::*;
    use crate::scheduler::measured::Transport;

    fn key(boot: &str, binding: &str) -> ChainKey {
        (
            Some(Transport {
                worker_boot: crate::ids::WorkerBootId::parse(boot).unwrap(),
                agent_epoch: crate::ids::AgentEpoch(1),
                policy: "p".into(),
            }),
            Some(binding.into()),
        )
    }
    fn attempt(started: u64, skewed: bool) -> crate::service::forward::Attempt {
        crate::service::forward::Attempt {
            started: Some(started),
            measurable: false,
            skewed,
            phases: Default::default(),
            outcome: Err(anyhow::anyhow!("cut at the cap")),
        }
    }

    #[test]
    fn one_attempt_is_measured_from_its_start_only_when_it_is_representative() {
        assert_eq!(
            transfer_span(None, Some((Some(100), true, false)), 130),
            Some((100, 30))
        );
        assert_eq!(
            transfer_span(None, Some((Some(100), false, false)), 130),
            None
        );
        assert_eq!(transfer_span(None, None, 130), None);
    }

    #[test]
    fn a_delivery_over_several_attempts_is_the_sum_of_them_without_the_pauses() {
        let mut chains = TransferChains::default();
        let k = key("boot-a", "src");
        // Two attempts cut at the cap (30 s each), 100 ms apart.
        chains.interrupted(&k, &attempt(1_000, false), 31_000);
        chains.interrupted(&k, &attempt(31_100, false), 61_100);
        let chain = chains.take(&k);
        assert_eq!(chain.map(|c| c.spent_ms), Some(60_000));
        // The third finds most files done and ends 3.9 s after it started (not
        // measurable alone: it resumed). 63_900 ms in all.
        let now = 65_100;
        assert_eq!(
            transfer_span(chain, Some((Some(61_200), false, false)), now),
            Some((now - 63_900, 63_900))
        );
        // The chain is consumed: the next delivery starts over.
        assert_eq!(chains.take(&k), None);
    }

    #[test]
    fn a_source_that_became_ready_between_attempts_is_the_time_already_spent() {
        let chain = Some(Chain {
            spent_ms: 30_000,
            skewed: false,
        });
        assert_eq!(transfer_span(chain, None, 40_000), Some((10_000, 30_000)));
        assert_eq!(
            transfer_span(chain, Some((Some(39_000), false, false)), 40_000),
            Some((9_000, 31_000))
        );
    }

    #[test]
    fn a_skewed_attempt_or_a_new_transport_identity_leaves_nothing_to_measure() {
        let mut chains = TransferChains::default();
        let k = key("boot-a", "src");
        chains.interrupted(&k, &attempt(0, true), 30_000);
        let chain = chains.take(&k);
        assert_eq!(
            transfer_span(chain, Some((Some(30_100), true, false)), 31_000),
            None
        );
        chains.interrupted(&k, &attempt(0, false), 30_000);
        let skewed_last = chains.take(&k);
        assert_eq!(
            transfer_span(skewed_last, Some((Some(30_100), false, true)), 31_000),
            None
        );
        // The agent restarted: what was spent before is dropped.
        chains.interrupted(&k, &attempt(0, false), 30_000);
        assert_eq!(chains.take(&key("boot-b", "src")), None);
        // A different source does not share the sum.
        chains.interrupted(&k, &attempt(0, false), 30_000);
        assert_eq!(chains.take(&key("boot-b", "other")), None);
    }

    #[test]
    fn the_followed_sources_are_bounded() {
        let mut chains = TransferChains::default();
        for index in 0..=TransferChains::MAX {
            chains.interrupted(&key("boot-a", &index.to_string()), &attempt(0, false), 1);
        }
        assert!(chains.chains.len() <= TransferChains::MAX);
    }
}
