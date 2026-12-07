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

type Answer = Option<Arc<Reply>>;

pub(super) struct RetryFlights {
    running: std::sync::Mutex<HashMap<String, watch::Receiver<Answer>>>,
    /// The flights, so that shutdown can wait for them.
    tasks: std::sync::Mutex<JoinSet<()>>,
    wait_ms: AtomicU64,
}

/// Removes the flight from the table however its task ends.
struct Ending {
    flights: Arc<RetryFlights>,
    key: String,
}
impl Drop for Ending {
    fn drop(&mut self) {
        self.flights.running.lock().unwrap().remove(&self.key);
    }
}

impl RetryFlights {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            running: Default::default(),
            tasks: Default::default(),
            wait_ms: AtomicU64::new(RETRY_WAIT.as_millis() as u64),
        })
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
        F: FnOnce() -> Fut,
        Fut: Future<Output = Reply> + Send + 'static,
    {
        let mut flight = {
            let mut running = self.running.lock().unwrap();
            match running.get(&key) {
                Some(flight) => flight.clone(),
                None => {
                    let (sender, flight) = watch::channel(None);
                    running.insert(key.clone(), flight.clone());
                    let work = start();
                    let ending = Ending {
                        flights: self.clone(),
                        key,
                    };
                    let mut tasks = self.tasks.lock().unwrap();
                    while tasks.try_join_next().is_some() {}
                    tasks.spawn(async move {
                        let reply = Arc::new(work.await);
                        // Gone before it is announced: a request after this
                        // starts a flight of its own and is answered by the
                        // store.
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
    #[tokio::test]
    async fn a_request_that_stops_waiting_leaves_the_flight_to_be_joined() {
        let flights = RetryFlights::new();
        flights.set_wait(Duration::from_millis(20));
        let starts = Arc::new(AtomicUsize::new(0));
        let (release, released) = oneshot::channel::<()>();
        let counted = starts.clone();
        let first = flights
            .answer("a".into(), move || async move {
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
            .answer("a".into(), || async { unreachable!("joined, not started") })
            .await;
        assert!(is_busy(&joined));
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        release.send(()).unwrap();
        flights.drain().await;
        assert_eq!(flights.in_flight(), 0);
    }

    /// Another request is another flight, and an ended flight leaves nothing
    /// behind: the next request with its key starts again.
    #[tokio::test]
    async fn keys_do_not_share_flights_and_an_ended_flight_is_forgotten() {
        let flights = RetryFlights::new();
        let starts = Arc::new(AtomicUsize::new(0));
        for key in ["a", "b", "a"] {
            let counted = starts.clone();
            let reply = flights
                .answer(key.into(), move || async move {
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
    #[tokio::test]
    async fn a_flight_that_panics_is_removed_and_answered() {
        let flights = RetryFlights::new();
        let reply = flights
            .answer("a".into(), || async { panic!("the flight fails") })
            .await;
        assert!(
            matches!(&*reply, Reply::ControlError { error } if error.code == crate::error::ErrorCode::CommunicationUnknown)
        );
        assert_eq!(flights.in_flight(), 0);
        flights.drain().await;
    }

    #[tokio::test]
    async fn drain_waits_for_the_flights() {
        let flights = RetryFlights::new();
        flights.set_wait(Duration::from_millis(10));
        let (release, released) = oneshot::channel::<()>();
        let first = flights
            .answer("a".into(), move || async move {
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
}
