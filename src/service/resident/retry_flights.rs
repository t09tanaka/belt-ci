//! The retries in progress, one per request.
//!
//! A retry waits for the captured inputs behind the delivery that holds them
//! (the in-process transfer slot is a FIFO, then the source lock and the
//! cross-process transfer lock). A client gives up after five seconds, so the
//! request is answered after [`RETRY_WAIT`] at the latest, but the wait itself
//! must not end with it: a retry that left the queue and joined it again at
//! its tail could starve behind a long run of deliveries. So the work of a
//! retry is a flight, a task of its own that keeps its place; the answer to
//! the request is the flight's, or "still waiting" (`SOURCE_BUSY`, which means
//! the request is in progress and the same one is to be sent again). A
//! request with the same key joins the flight that is running. A flight that
//! has ended is gone: its retry was accepted (the same request is answered
//! with the stored receipt, spec 25.3) or refused (the store refuses it
//! again), so nothing is kept for the client that never asks again.
use super::*;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};

/// How long one request waits for its flight. Under the client's response
/// timeout, so the answer is definite instead of a timeout that leaves the
/// outcome unknown.
pub(super) const RETRY_WAIT: Duration = Duration::from_secs(3);

/// How long a flight that is still waiting for its inputs lives without a
/// request for it. The client sends again every 3.5 seconds or so (the wait
/// above, its pause, and a few seconds of connecting at worst), so a live
/// client is far inside this.
pub(super) const RETRY_IDLE: Duration = Duration::from_secs(30);

type Answer = Option<Arc<Reply>>;
type Running = (watch::Receiver<Answer>, Arc<Progress>);

/// What a flight shares with the requests for it.
pub(super) struct Progress {
    base: tokio::time::Instant,
    /// Milliseconds after `base` of the latest request for the flight.
    asked_ms: AtomicU64,
    leased: std::sync::atomic::AtomicBool,
}
impl Progress {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            base: tokio::time::Instant::now(),
            asked_ms: AtomicU64::new(0),
            leased: Default::default(),
        })
    }
    fn asked(&self) {
        self.asked_ms
            .store(self.base.elapsed().as_millis() as u64, Ordering::Relaxed);
    }
    /// The flight holds its inputs: from here on it is not dropped for want of
    /// a client.
    pub(super) fn leased(&self) {
        self.leased.store(true, Ordering::SeqCst);
    }
    /// Ends when nobody has asked for `idle` and the inputs are not held;
    /// never ends once they are.
    async fn deserted(&self, idle: Duration) {
        loop {
            if self.leased.load(Ordering::SeqCst) {
                return std::future::pending().await;
            }
            let due =
                self.base + Duration::from_millis(self.asked_ms.load(Ordering::Relaxed)) + idle;
            if tokio::time::Instant::now() >= due {
                return;
            }
            tokio::time::sleep_until(due).await;
        }
    }
}

pub(super) struct RetryFlights {
    running: std::sync::Mutex<HashMap<String, Running>>,
    /// The flights, so that shutdown can wait for them.
    tasks: std::sync::Mutex<JoinSet<()>>,
    wait_ms: AtomicU64,
    idle_ms: AtomicU64,
    /// Set when a flight panicked: the resident fails, as it does for a
    /// request that panicked.
    panicked: watch::Sender<bool>,
}

/// Removes the flight from the table however its task ends.
struct Ending {
    flights: Arc<RetryFlights>,
    key: String,
    /// Set when the flight ran to its end; a flight that is dropped without it
    /// panicked (the runtime drops a panicked task's future after the unwind,
    /// so `thread::panicking` cannot tell).
    completed: bool,
}
impl Drop for Ending {
    fn drop(&mut self) {
        if !self.completed {
            self.flights.panicked.send_replace(true);
        }
        self.flights.running.lock().unwrap().remove(&self.key);
    }
}

impl RetryFlights {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            running: Default::default(),
            tasks: Default::default(),
            wait_ms: AtomicU64::new(RETRY_WAIT.as_millis() as u64),
            idle_ms: AtomicU64::new(RETRY_IDLE.as_millis() as u64),
            panicked: watch::channel(false).0,
        })
    }
    /// Ends when a flight has panicked (never otherwise).
    pub(super) async fn panicked(&self) {
        let mut seen = self.panicked.subscribe();
        // The sender is ours and lives as long as `self`.
        let _ = seen.wait_for(|panicked| *panicked).await;
    }
    #[cfg(test)]
    pub(super) fn set_idle(&self, idle: Duration) {
        self.idle_ms
            .store(idle.as_millis() as u64, Ordering::Relaxed);
    }
    #[cfg(test)]
    pub(super) fn set_wait(&self, wait: Duration) {
        self.wait_ms
            .store(wait.as_millis() as u64, Ordering::Relaxed);
    }
    #[cfg(test)]
    pub(super) fn in_flight(&self) -> usize {
        self.running.lock().unwrap().len()
    }
    /// The answer of the flight for `key`, started from `start` when none is
    /// running; `SOURCE_BUSY` when it has not ended within the wait.
    pub(super) async fn answer<F, Fut>(self: &Arc<Self>, key: String, start: F) -> Arc<Reply>
    where
        F: FnOnce(Arc<Progress>) -> Fut,
        Fut: Future<Output = Reply> + Send + 'static,
    {
        let mut flight = {
            let mut running = self.running.lock().unwrap();
            match running.get(&key) {
                Some((flight, progress)) => {
                    progress.asked();
                    flight.clone()
                }
                None => {
                    let (sender, flight) = watch::channel(None);
                    let progress = Progress::new();
                    running.insert(key.clone(), (flight.clone(), progress.clone()));
                    let idle = Duration::from_millis(self.idle_ms.load(Ordering::Relaxed));
                    let work = start(progress.clone());
                    let ending = Ending {
                        flights: self.clone(),
                        key,
                        completed: false,
                    };
                    let mut tasks = self.tasks.lock().unwrap();
                    while tasks.try_join_next().is_some() {}
                    tasks.spawn(async move {
                        let reply = tokio::select! {
                            biased;
                            reply = work => Arc::new(reply),
                            _ = progress.deserted(idle) => Arc::new(Reply::ControlError {
                                error: crate::error::ApiError::new(
                                    crate::error::ErrorCode::CommunicationUnknown,
                                    "no client was waiting for the retry any more; nothing was accepted",
                                ),
                            }),
                        };
                        // Gone before it is announced: a request after this
                        // starts a flight of its own and is answered by the
                        // store.
                        let mut ending = ending;
                        ending.completed = true;
                        drop(ending);
                        let _ = sender.send(Some(reply));
                    });
                    flight
                }
            }
        };
        let wait = Duration::from_millis(self.wait_ms.load(Ordering::Relaxed));
        enum Waited {
            Answer(Arc<Reply>),
            Ended,
            Late,
        }
        let waited = match tokio::time::timeout(wait, flight.wait_for(Option::is_some)).await {
            Ok(Ok(answer)) => match answer.clone() {
                Some(answer) => Waited::Answer(answer),
                None => Waited::Ended,
            },
            Ok(Err(_)) => Waited::Ended,
            Err(_) => Waited::Late,
        };
        match waited {
            Waited::Answer(answer) => answer,
            Waited::Ended => Arc::new(Reply::ControlError {
                error: crate::error::ApiError::new(
                    crate::error::ErrorCode::CommunicationUnknown,
                    "the retry ended without an answer",
                ),
            }),
            Waited::Late => Arc::new(Reply::ControlError {
                error: crate::error::ApiError::new(
                    crate::error::ErrorCode::SourceBusy,
                    "the retry is waiting for its captured inputs; send the same request again",
                ),
            }),
        }
    }
    /// Wait for the flights to end. They stop on the resident's stop signal.
    pub(super) async fn drain(&self) {
        let mut tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
        while tasks.join_next().await.is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn accepted() -> Reply {
        Reply::Stopping
    }
    fn is_busy(reply: &Reply) -> bool {
        matches!(reply, Reply::ControlError { error } if error.code == crate::error::ErrorCode::SourceBusy)
    }

    /// The request that gives up waiting does not end the flight, and the
    /// same request joins it instead of starting another one (which would
    /// queue behind every delivery again).
    #[tokio::test(start_paused = true)]
    async fn a_request_that_stops_waiting_leaves_the_flight_to_be_joined() {
        let flights = RetryFlights::new();
        flights.set_wait(Duration::from_millis(20));
        let starts = Arc::new(AtomicUsize::new(0));
        let (release, released) = oneshot::channel::<()>();
        let counted = starts.clone();
        let first = flights
            .answer("a".into(), move |_| async move {
                counted.fetch_add(1, Ordering::SeqCst);
                let _ = released.await;
                accepted()
            })
            .await;
        assert!(is_busy(&first));
        assert_eq!(flights.in_flight(), 1);
        // The same request joins the flight that still runs: its own start is
        // never called (it would queue behind every delivery again).
        let joined = flights
            .answer("a".into(), |_| async {
                unreachable!("joined, not started")
            })
            .await;
        assert!(is_busy(&joined));
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        release.send(()).unwrap();
        flights.drain().await;
        assert_eq!(flights.in_flight(), 0);
    }

    /// Another request is another flight, and an ended flight leaves nothing
    /// behind: the next request with its key starts again.
    #[tokio::test(start_paused = true)]
    async fn keys_do_not_share_flights_and_an_ended_flight_is_forgotten() {
        let flights = RetryFlights::new();
        let starts = Arc::new(AtomicUsize::new(0));
        for key in ["a", "b", "a"] {
            let counted = starts.clone();
            let reply = flights
                .answer(key.into(), move |_| async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    accepted()
                })
                .await;
            assert!(matches!(*reply, Reply::Stopping));
            assert_eq!(flights.in_flight(), 0);
        }
        assert_eq!(starts.load(Ordering::SeqCst), 3);
    }

    /// A flight that panics is removed and its waiters are answered.
    #[tokio::test(start_paused = true)]
    async fn a_flight_that_panics_is_removed_and_answered() {
        let flights = RetryFlights::new();
        let reply = flights
            .answer("a".into(), |_| async { panic!("the flight fails") })
            .await;
        assert!(
            matches!(&*reply, Reply::ControlError { error } if error.code == crate::error::ErrorCode::CommunicationUnknown)
        );
        assert_eq!(flights.in_flight(), 0);
        flights.drain().await;
    }

    #[tokio::test(start_paused = true)]
    async fn drain_waits_for_the_flights() {
        let flights = RetryFlights::new();
        flights.set_wait(Duration::from_millis(10));
        let (release, released) = oneshot::channel::<()>();
        let first = flights
            .answer("a".into(), move |_| async move {
                let _ = released.await;
                accepted()
            })
            .await;
        assert!(is_busy(&first));
        let drained = tokio::spawn({
            let flights = flights.clone();
            async move { flights.drain().await }
        });
        tokio::task::yield_now().await;
        assert!(!drained.is_finished());
        release.send(()).unwrap();
        drained.await.unwrap();
        assert_eq!(flights.in_flight(), 0);
    }

    /// The resident learns that a flight panicked, and only then.
    #[tokio::test(start_paused = true)]
    async fn a_panic_is_signalled_and_nothing_else_is() {
        let flights = RetryFlights::new();
        let quiet = tokio::time::timeout(Duration::from_secs(1), flights.panicked()).await;
        assert!(quiet.is_err());
        flights.answer("ok".into(), |_| async { accepted() }).await;
        assert!(
            tokio::time::timeout(Duration::from_secs(1), flights.panicked())
                .await
                .is_err()
        );
        flights
            .answer("bad".into(), |_| async { panic!("the flight fails") })
            .await;
        tokio::time::timeout(Duration::from_secs(1), flights.panicked())
            .await
            .expect("signalled");
    }

    /// A flight that is still waiting for its inputs and that nobody asks for
    /// is dropped without running on (so it never accepts anything).
    #[tokio::test(start_paused = true)]
    async fn a_waiting_flight_nobody_asks_for_is_dropped() {
        let flights = RetryFlights::new();
        flights.set_wait(Duration::from_millis(10));
        flights.set_idle(Duration::from_secs(30));
        let reached_end = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ended = reached_end.clone();
        let first = flights
            .answer("a".into(), move |_| async move {
                std::future::pending::<()>().await;
                ended.store(true, Ordering::SeqCst);
                accepted()
            })
            .await;
        assert!(is_busy(&first));
        // Asking again renews the time.
        tokio::time::sleep(Duration::from_secs(20)).await;
        let again = flights
            .answer("a".into(), |_| async { unreachable!() })
            .await;
        assert!(is_busy(&again));
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert_eq!(flights.in_flight(), 1);
        // Nobody asks for 30 seconds: it is gone, and its work never ran on.
        tokio::time::sleep(Duration::from_secs(11)).await;
        assert_eq!(flights.in_flight(), 0);
        assert!(!reached_end.load(Ordering::SeqCst));
        flights.drain().await;
    }

    /// Once it holds its inputs it runs to its end, asked for or not.
    #[tokio::test(start_paused = true)]
    async fn a_flight_that_holds_its_inputs_is_not_dropped() {
        let flights = RetryFlights::new();
        flights.set_wait(Duration::from_millis(10));
        flights.set_idle(Duration::from_secs(30));
        let (release, released) = oneshot::channel::<()>();
        let first = flights
            .answer("a".into(), move |progress| async move {
                progress.leased();
                let _ = released.await;
                accepted()
            })
            .await;
        assert!(is_busy(&first));
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert_eq!(flights.in_flight(), 1);
        release.send(()).unwrap();
        flights.drain().await;
        assert_eq!(flights.in_flight(), 0);
    }
}
