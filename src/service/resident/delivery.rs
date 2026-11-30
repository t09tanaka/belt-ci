//! Independent, bounded delivery jobs for one verified worker connection.
//! A future connection owner can use these jobs without routing source IO through ticks.
use super::*;
use crate::coordinator::InputGate;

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
    let mut timer = tokio::time::interval(Duration::from_millis(100));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        if *input_stop.borrow() {
            return Ok(());
        }
        tokio::select! { _=input_stop.changed()=>return Ok(()), _=timer.tick()=>{} }
        let owner = coordinator.clone();
        let id = worker_id.clone();
        let snapshot = gate.placement_inputs();
        let generation = snapshot.generation;
        let ready = snapshot.ready;
        let needed =
            tokio::task::spawn_blocking(move || -> crate::storage::Result<Vec<(RunId, bool)>> {
                let mut needed = Vec::new();
                for input in ready {
                    let (queued, live) = owner.store().input_need(&input.run_id, &id)?;
                    if queued || live {
                        needed.push((input.run_id, queued));
                    }
                }
                Ok(needed)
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
        live_cursor = live.last().map(|(cursor, _)| *cursor);
        queued_cursor = queued.last().map(|(cursor, _)| *cursor);
        let preferred = gate.preferred();
        let mut discovered = std::collections::BTreeSet::new();
        for task in preferred
            .into_iter()
            .chain(live.into_iter().chain(queued).map(|(_, task)| task))
        {
            if !discovered.insert(task.run_id.clone()) {
                continue;
            }
            if gate.snapshot().len() >= 64 {
                break;
            }
            let Some(source) = task.source_id else {
                continue;
            };
            let Ok(spec) = serde_json::from_value::<TaskSpec>(task.spec) else {
                continue;
            };
            let generation = gate.generation();
            let input = crate::coordinator::ReadyInput {
                run_id: task.run_id,
                source_id: source.clone(),
                manifest_digest: spec.manifest_digest.clone(),
            };
            if gate.snapshot().contains(&input) {
                continue;
            }
            let source_guard = match capture.sources.mutation_guard() {
                Ok(guard) => Arc::new(guard),
                Err(_) => continue,
            };
            if source_guard.ensure_run_available(&input.run_id).is_err() {
                gate.fail_preference(&input.run_id);
                continue;
            }
            let Some(ci_id) = crate::source::classify::ci_id_of(&input.source_id) else {
                continue;
            };
            if source_guard.ensure_source_available(&ci_id).is_err() {
                continue;
            }
            // Verify first so legacy submissions with preseeded worker inputs
            // recover after restart without requiring a parent capture manifest.
            let verified = super::super::forward::verify(&worker, &source, &mut input_stop)
                .await
                .is_ok_and(|v| v.ready);
            // The nested forwarding cancellation wait may have consumed the
            // watch change; observe its current value before any further IO.
            if *input_stop.borrow() {
                return Ok(());
            }
            let mut transfer_started = None;
            let mut transfer_wait_ms = 0;
            let mut source_ms = 0;
            let mut plan_ms = 0;
            let query = crate::scheduler::measured::CostQuery::task(
                &serde_json::to_value(&spec)?,
                Some(source.as_str()),
                gate.cost_transport(),
            );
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
                    let digest = Digest::parse(&manifest.manifest_digest).or_else(|_| {
                        Digest::parse(&format!("sha256:{}", manifest.manifest_digest))
                    })?;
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
                let valid = tokio::select! { _=input_stop.changed()=>return Ok(()), result=validation=>result? };
                if valid.is_err() {
                    gate.fail_preference(&input.run_id);
                    continue;
                }
                if verified {
                    true
                } else {
                    let waiting = std::time::Instant::now();
                    let transfer = tokio::select! { _=input_stop.changed()=>return Ok(()), guard=capture.transfer.clone().lock_owned()=>guard };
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
                            &client, epoch, store, &source, env, stopped, transfer,
                        )
                        .await
                    });
                    let delivered = tokio::select! {
                        _=input_stop.changed()=> { let _=cancel.send(true); return Ok(()); },
                        _ = tokio::time::sleep(Duration::from_secs(30)) => { let _=cancel.send(true); tokio::select! { _=input_stop.changed()=>return Ok(()), result=job=>result?.is_ok() } },
                        result=&mut job=>match result? {Ok(started)=>{transfer_started=started;true},Err(_)=>false},
                    };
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
                        let sent = tokio::select! { _=input_stop.changed()=>return Ok(()), sent=sent=>sent };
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
                        }
                        sent.is_ok()
                    }
                };
            if !delivered {
                gate.fail_preference(&input.run_id);
            }
            if delivered
                && !*input_stop.borrow()
                && gate.publish_verified(generation, input.clone())
                && query.transport == gate.cost_transport()
            {
                if let Some(started) = transfer_started {
                    let now = crate::platform::monotonic_ms();
                    if let Some(duration) = now.checked_sub(started) {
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
                    if let Some(line) = event_write_failure(&written) {
                        eprintln!("{line}");
                    }
                }
            }
        }
    }
}

/// The line for an event that was not written: the store refused it, or the
/// task that wrote it did not finish. `None` when it was written.
fn event_write_failure<T, E: std::fmt::Display>(
    written: &Result<Result<T, E>, tokio::task::JoinError>,
) -> Option<String> {
    match written {
        Ok(Ok(_)) => None,
        Ok(Err(error)) => Some(format!("event ci_input_delivered not written: {error}")),
        Err(error) => Some(format!("event ci_input_delivered task failed: {error}")),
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
    let mut timer = tokio::time::interval(Duration::from_millis(100));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sent = std::collections::BTreeSet::<(u64, AttemptId, Generation)>::new();
    let mut next = None;
    loop {
        tokio::select! { _ = secret_stop.changed() => return Ok(()), _ = timer.tick() => {} }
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
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_lost_event_write_is_reported_and_a_written_one_is_not() {
        let ok: Result<Result<(), String>, _> = tokio::spawn(async { Ok(()) }).await;
        assert_eq!(event_write_failure(&ok), None);
        let refused: Result<Result<(), String>, _> =
            tokio::spawn(async { Err("disk full".to_owned()) }).await;
        assert_eq!(
            event_write_failure(&refused).unwrap(),
            "event ci_input_delivered not written: disk full"
        );
        let lost: Result<Result<(), String>, _> = tokio::spawn(async { panic!("boom") }).await;
        assert!(event_write_failure(&lost)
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
}
