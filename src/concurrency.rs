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
    use std::time::{Duration, Instant};

    #[tokio::test]
    async fn outputs_follow_the_order_of_the_futures() {
        let out = bounded(
            3,
            [30u64, 1, 10, 5, 0].into_iter().map(|ms| async move {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                ms
            }),
        )
        .await;
        assert_eq!(out, vec![30, 1, 10, 5, 0]);
    }

    #[tokio::test]
    async fn no_more_than_the_limit_run_at_once_and_they_do_run_together() {
        let (now, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let started = Instant::now();
        let out = bounded(
            4,
            (0..8).map(|n| {
                let (now, most) = (&now, &most);
                async move {
                    let running = now.fetch_add(1, Ordering::SeqCst) + 1;
                    most.fetch_max(running, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    now.fetch_sub(1, Ordering::SeqCst);
                    n
                }
            }),
        )
        .await;
        assert_eq!(out, (0..8).collect::<Vec<_>>());
        assert_eq!(most.load(Ordering::SeqCst), 4);
        // two waves of 40 ms, not eight in a row
        assert!(started.elapsed() < Duration::from_millis(200));
    }

    #[tokio::test]
    async fn a_limit_of_zero_still_runs_one_at_a_time() {
        let most = AtomicUsize::new(0);
        let now = AtomicUsize::new(0);
        let out = bounded(
            0,
            (0..3).map(|n| {
                let (now, most) = (&now, &most);
                async move {
                    most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    now.fetch_sub(1, Ordering::SeqCst);
                    n
                }
            }),
        )
        .await;
        assert_eq!(out, vec![0, 1, 2]);
        assert_eq!(most.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn nothing_to_run_is_nothing_back() {
        let out: Vec<u8> = bounded(4, Vec::<std::future::Ready<u8>>::new()).await;
        assert!(out.is_empty());
    }
}
