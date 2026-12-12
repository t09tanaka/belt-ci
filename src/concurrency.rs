//! Running futures side by side with a bound, without a runtime of its own:
//! the futures are polled on the task that awaits [`bounded`].

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;

/// Drive `futures` to their ends with at most `limit` (at least one) in
/// flight at once; the next starts when one ends. The outputs are in the
/// order of the futures, whichever ended first.
pub(crate) async fn bounded<I, F>(limit: usize, futures: I) -> Vec<F::Output>
where
    I: IntoIterator<Item = F>,
    F: Future,
{
    let limit = limit.max(1);
    let mut waiting = futures.into_iter().enumerate();
    let mut running: Vec<(usize, Pin<Box<F>>)> = Vec::new();
    let mut done: Vec<Option<F::Output>> = Vec::new();
    std::future::poll_fn(|cx| loop {
        while running.len() < limit {
            let Some((index, future)) = waiting.next() else {
                break;
            };
            done.push(None);
            running.push((index, Box::pin(future)));
        }
        if running.is_empty() {
            return Poll::Ready(());
        }
        let mut finished = false;
        let mut at = 0;
        while at < running.len() {
            match running[at].1.as_mut().poll(cx) {
                Poll::Ready(out) => {
                    let (index, _) = running.swap_remove(at);
                    done[index] = Some(out);
                    finished = true;
                }
                Poll::Pending => at += 1,
            }
        }
        if !finished {
            return Poll::Pending;
        }
    })
    .await;
    done.into_iter().flatten().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// Run `future` to its end on a thread of its own and wait for it at
    /// most two seconds. A `bounded` that never returns spins inside a poll,
    /// where no timer of the runtime can stop it, so the wait is on the
    /// outside: the test fails at once and the spinning thread is left.
    fn within<T: Send + 'static>(future: impl Future<Output = T> + Send + 'static) -> T {
        let (send, receive) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _ = send.send(runtime.block_on(future));
        });
        receive
            .recv_timeout(Duration::from_secs(2))
            .expect("bounded did not end within 2 s")
    }

    #[test]
    fn outputs_follow_the_order_of_the_futures() {
        let out = within(bounded(
            3,
            [30u64, 1, 10, 5, 0].into_iter().map(|ms| async move {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                ms
            }),
        ));
        assert_eq!(out, vec![30, 1, 10, 5, 0]);
    }

    #[test]
    fn no_more_than_the_limit_run_at_once_and_they_do_run_together() {
        let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let started = Instant::now();
        let futures: Vec<_> = (0..8)
            .map(|n| {
                let (now, most) = (now.clone(), most.clone());
                async move {
                    let running = now.fetch_add(1, Ordering::SeqCst) + 1;
                    most.fetch_max(running, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    now.fetch_sub(1, Ordering::SeqCst);
                    n
                }
            })
            .collect();
        let out = within(bounded(4, futures));
        assert_eq!(out, (0..8).collect::<Vec<_>>());
        assert_eq!(most.load(Ordering::SeqCst), 4);
        // two waves of 40 ms, not eight in a row
        assert!(started.elapsed() < Duration::from_millis(200));
    }

    #[test]
    fn a_limit_of_zero_still_runs_one_at_a_time() {
        let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let futures: Vec<_> = (0..3)
            .map(|n| {
                let (now, most) = (now.clone(), most.clone());
                async move {
                    most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    now.fetch_sub(1, Ordering::SeqCst);
                    n
                }
            })
            .collect();
        let out = within(bounded(0, futures));
        assert_eq!(out, vec![0, 1, 2]);
        assert_eq!(most.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn futures_that_end_at_once_and_ones_that_wait_all_end() {
        // Ready on the first poll, in a wave larger than the limit.
        let out = within(bounded(2, (0..5).map(|n| async move { n })));
        assert_eq!(out, vec![0, 1, 2, 3, 4]);
        // Some end on the first poll while another is still pending.
        let out = within(bounded(
            3,
            [0u64, 20, 0, 0].into_iter().map(|ms| async move {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                ms
            }),
        ));
        assert_eq!(out, vec![0, 20, 0, 0]);
    }

    #[test]
    fn nothing_to_run_is_nothing_back() {
        let out: Vec<u8> = within(bounded(4, Vec::<std::future::Ready<u8>>::new()));
        assert!(out.is_empty());
    }
}
