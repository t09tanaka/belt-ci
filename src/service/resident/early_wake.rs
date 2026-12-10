//! Paces a loop that runs on its heartbeat and also early, when a signal
//! says there is something for it to do.
//!
//! A signal is a `watch` channel: many signals sent while the loop is busy
//! or waiting out its gap are one change, so a burst costs one early pass.
//! The loop marks the signal seen just before its pass begins, so a signal
//! sent during the pass wakes the next wait (none is lost), and a pass never
//! starts sooner than `gap` after the last one began, whatever its own
//! writes signal (it cannot spin).
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{Instant, Interval};

/// Why the loop woke.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Woke {
    /// The heartbeat: everything the loop does on its cadence.
    Heartbeat,
    /// The extra deadline the caller gave (see [`EarlyWake::next`]).
    Due,
    /// The signal: only what the signal is about.
    Signal,
}

pub(super) struct EarlyWake {
    gap: Duration,
    last: Option<Instant>,
    /// False once every sender of the signal is gone: `changed` would then
    /// return at once forever, so the loop goes on with its heartbeat only.
    live: bool,
}

impl EarlyWake {
    pub(super) fn new(gap: Duration) -> EarlyWake {
        EarlyWake {
            gap,
            last: None,
            live: true,
        }
    }

    /// Waits for the heartbeat, `due` (when given) or the signal, and marks
    /// the signal seen. `None` when `stop` changed: the loop ends.
    pub(super) async fn next(
        &mut self,
        timer: &mut Interval,
        due: Option<Duration>,
        signal: &mut watch::Receiver<u64>,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<Woke> {
        let woke = tokio::select! {
            _ = stop.changed() => return None,
            _ = timer.tick() => Woke::Heartbeat,
            _ = tokio::time::sleep(due.unwrap_or_default()), if due.is_some() => Woke::Due,
            changed = signal.changed(), if self.live => match changed {
                Ok(()) => Woke::Signal,
                Err(_) => {
                    self.live = false;
                    // Nothing more will come: wait for the heartbeat.
                    tokio::select! {
                        _ = stop.changed() => return None,
                        _ = timer.tick() => Woke::Heartbeat,
                    }
                }
            },
        };
        if woke == Woke::Signal {
            if let Some(last) = self.last {
                // Signals sent meanwhile are folded into this one pass.
                tokio::select! {
                    _ = stop.changed() => return None,
                    _ = tokio::time::sleep_until(last + self.gap) => {},
                }
            }
        }
        // Seen before the pass reads anything: a signal sent during the pass
        // wakes the next wait.
        signal.borrow_and_update();
        self.last = Some(Instant::now());
        Some(woke)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEARTBEAT: Duration = Duration::from_secs(5);
    const GAP: Duration = Duration::from_millis(250);

    struct Loop {
        wake: EarlyWake,
        timer: Interval,
        signal: watch::Receiver<u64>,
        stop: watch::Receiver<bool>,
        _stop: watch::Sender<bool>,
    }

    fn looping(signal: watch::Receiver<u64>) -> Loop {
        let (stop_tx, stop) = watch::channel(false);
        let mut timer = tokio::time::interval(HEARTBEAT);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Loop {
            wake: EarlyWake::new(GAP),
            timer,
            signal,
            stop,
            _stop: stop_tx,
        }
    }

    impl Loop {
        /// The wakes until `until`, with when each happened.
        async fn wakes_until(&mut self, until: Instant) -> Vec<(Woke, Instant)> {
            let mut seen = Vec::new();
            loop {
                let next = self
                    .wake
                    .next(&mut self.timer, None, &mut self.signal, &mut self.stop);
                tokio::select! {
                    woke = next => seen.push((woke.unwrap(), Instant::now())),
                    _ = tokio::time::sleep_until(until) => return seen,
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_loop_wakes_only_on_its_heartbeat() {
        let (_tx, rx) = watch::channel(0u64);
        let mut l = looping(rx);
        let start = Instant::now();
        let wakes = l
            .wakes_until(start + HEARTBEAT * 12 - Duration::from_millis(1))
            .await;
        // The first heartbeat is at once, then one every heartbeat.
        assert_eq!(wakes.len(), 12, "{wakes:?}");
        assert!(wakes.iter().all(|(w, _)| *w == Woke::Heartbeat));
    }

    #[tokio::test(start_paused = true)]
    async fn a_loop_whose_signal_is_gone_does_not_spin() {
        let (tx, rx) = watch::channel(0u64);
        drop(tx);
        let mut l = looping(rx);
        let start = Instant::now();
        let wakes = l
            .wakes_until(start + HEARTBEAT * 4 - Duration::from_millis(1))
            .await;
        assert_eq!(wakes.len(), 4, "{wakes:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_signal_wakes_the_loop_long_before_the_heartbeat() {
        let (tx, rx) = watch::channel(0u64);
        let mut l = looping(rx);
        let start = Instant::now();
        // The first heartbeat, at once.
        assert_eq!(l.wakes_until(start + GAP * 2).await.len(), 1);
        let sent = Instant::now();
        tx.send_modify(|n| *n += 1);
        let wakes = l.wakes_until(sent + GAP * 2).await;
        assert_eq!(wakes.len(), 1, "{wakes:?}");
        assert_eq!(wakes[0].0, Woke::Signal);
        // The last pass began more than the gap ago: no wait at all.
        assert_eq!(wakes[0].1, sent);
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_of_signals_is_one_early_pass_after_the_gap() {
        let (tx, rx) = watch::channel(0u64);
        let tx = std::sync::Arc::new(tx);
        let mut l = looping(rx);
        let start = Instant::now();
        let sender = tx.clone();
        // A signal every millisecond for a whole heartbeat, also sent by the
        // passes themselves in a loop that would otherwise spin.
        let burst = tokio::spawn(async move {
            for _ in 0..HEARTBEAT.as_millis() {
                sender.send_modify(|n| *n += 1);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        let wakes = l.wakes_until(start + HEARTBEAT).await;
        burst.await.unwrap();
        // At most one early pass per gap, besides the heartbeats (the one at
        // once and the one at the end), and an early pass never comes
        // sooner than the gap after the pass before it.
        let most = (HEARTBEAT.as_millis() / GAP.as_millis()) as usize + 2;
        assert!(wakes.len() <= most, "{} > {most}", wakes.len());
        assert!(wakes.len() >= 2, "{wakes:?}");
        for pair in wakes.windows(2).filter(|p| p[1].0 == Woke::Signal) {
            assert!(pair[1].1 - pair[0].1 >= GAP, "{pair:?}");
        }
        // Once the burst is over, the loop is back on its heartbeat.
        let after = l
            .wakes_until(start + HEARTBEAT * 4 - Duration::from_millis(1))
            .await;
        assert!(after.len() <= 4, "{after:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn many_signals_while_waiting_out_the_gap_are_one_pass() {
        let (tx, rx) = watch::channel(0u64);
        let mut l = looping(rx);
        let start = Instant::now();
        assert_eq!(
            l.wakes_until(start + Duration::from_millis(1)).await.len(),
            1
        );
        for _ in 0..100 {
            tx.send_modify(|n| *n += 1);
        }
        let wakes = l
            .wakes_until(start + HEARTBEAT - Duration::from_millis(1))
            .await;
        assert_eq!(wakes.len(), 1, "{wakes:?}");
        assert_eq!(wakes[0], (Woke::Signal, start + GAP));
    }
}
