//! Pure pacing and timing decisions of the coordinator's tick.
//!
//! * [`FollowPace`]: how soon the next tick comes. The coordinator learns
//!   what a worker did only by following it, so while an attempt is on its
//!   way to running (preparing, starting, or placed and not yet
//!   acknowledged), or a task waits to be placed, the next tick comes soon;
//!   while commands run, or an attempt waits for a free slot on its worker,
//!   it follows about once a second; otherwise the heartbeat is enough.
//! * [`clamp_receipt`] and [`edge_times`]: the time a receipt or a state
//!   edge is recorded with. The worker's own time is used, kept between what
//!   the coordinator already knew and now, so a worker with a wrong clock
//!   cannot put an edge in the past of the attempt or in the future.

use std::time::Duration;

/// The wait while attempts are being prepared or started, or tasks wait for a
/// place.
pub const FAST: Duration = Duration::from_millis(250);
/// The wait while commands run, or attempts wait for a free slot.
pub const RUNNING: Duration = Duration::from_secs(1);
/// How many ticks in a row may come at [`FAST`] only because a task is
/// queued while nothing runs, or a placement is not yet acknowledged (a wait
/// for something a tick cannot bring, such as a capable or a responsive
/// worker, must not keep the loop busy for ever).
pub const QUEUE_ONLY_FAST_TICKS: u32 = 40;

/// What the last tick saw, as far as the pace goes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Hints {
    /// An attempt was answered `preparing` or `starting`.
    pub preparing: bool,
    /// An attempt was placed or sent and the worker has not acknowledged it.
    pub unacked: bool,
    /// An attempt was answered `accepted`, `ready`, `active`, `cancelling`
    /// or `finalizing`: held or running, so nothing to bring soon.
    pub running: bool,
    /// A task is queued after the tick.
    pub queued: bool,
}

#[derive(Debug, Default)]
pub struct FollowPace {
    queue_only: u32,
}

impl FollowPace {
    /// The wait before the next tick; `None` for the heartbeat.
    pub fn after(&mut self, hints: Hints) -> Option<Duration> {
        if hints.preparing {
            self.queue_only = 0;
            return Some(FAST);
        }
        // Running attempts take the queue's early ticks away, but not an
        // unacknowledged placement's.
        if hints.unacked || (hints.queued && !hints.running) {
            self.queue_only = self.queue_only.saturating_add(1);
            if self.queue_only <= QUEUE_ONLY_FAST_TICKS {
                return Some(FAST);
            }
        } else {
            self.queue_only = 0;
        }
        hints.running.then_some(RUNNING)
    }
}

/// The shorter of two waits, `None` being the heartbeat (the longest).
pub fn sooner(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, None) => a,
        (None, b) => b,
    }
}

/// The time to record for something the worker reported at `reported`:
/// never before `floor` (what the coordinator already knew of the attempt)
/// and never after `now`. Without a report it is `now`.
pub fn clamp_receipt(reported: Option<u64>, floor: u64, now: u64) -> u64 {
    // A floor in the future (a clock that stepped back) gives way to now.
    let floor = floor.min(now);
    reported.map_or(now, |at| at.clamp(floor, now))
}

/// The times of a run of state edges that are recorded together, in order.
/// `reported` is what the worker said for each edge (`None` when it said
/// nothing of that one): such an edge takes the time of the next edge that
/// has one, or `now`, since the coordinator cannot have missed it by more
/// than the edges after it. Every time is clamped by [`clamp_receipt`], and
/// none is before the one before it.
pub fn edge_times(reported: &[Option<u64>], floor: u64, now: u64) -> Vec<u64> {
    let mut times = Vec::with_capacity(reported.len());
    let mut prev = floor.min(now);
    for i in 0..reported.len() {
        let at = reported[i..].iter().find_map(|t| *t);
        let t = clamp_receipt(at, prev, now);
        times.push(t);
        prev = t;
    }
    times
}

#[cfg(test)]
mod tests {
    use super::*;

    const NONE: Hints = Hints {
        preparing: false,
        unacked: false,
        running: false,
        queued: false,
    };

    #[test]
    fn an_attempt_on_its_way_to_running_is_followed_fast() {
        let mut p = FollowPace::default();
        let h = Hints {
            preparing: true,
            ..NONE
        };
        assert_eq!(p.after(h), Some(FAST));
        let both = Hints {
            running: true,
            queued: true,
            ..h
        };
        assert_eq!(p.after(both), Some(FAST));
    }

    #[test]
    fn running_attempts_are_followed_every_second() {
        let mut p = FollowPace::default();
        let h = Hints {
            running: true,
            ..NONE
        };
        assert_eq!(p.after(h), Some(RUNNING));
        let queued = Hints { queued: true, ..h };
        assert_eq!(p.after(queued), Some(RUNNING));
    }

    #[test]
    fn a_held_attempt_is_followed_every_second_not_fast() {
        // `accepted` and `ready` are counted as running by the coordinator:
        // a long wait for a free slot stays at the running pace.
        let mut p = FollowPace::default();
        let held = Hints {
            running: true,
            queued: true,
            ..NONE
        };
        for _ in 0..QUEUE_ONLY_FAST_TICKS * 3 {
            assert_eq!(p.after(held), Some(RUNNING));
        }
    }

    #[test]
    fn an_unacknowledged_placement_is_fast_for_a_while_only() {
        let mut p = FollowPace::default();
        let u = Hints {
            unacked: true,
            ..NONE
        };
        for _ in 0..QUEUE_ONLY_FAST_TICKS {
            assert_eq!(p.after(u), Some(FAST));
        }
        assert_eq!(p.after(u), None);
        assert_eq!(p.after(u), None);
        // Other attempts running: the running pace after the cutoff, and
        // the cutoff is not given back by them.
        let ur = Hints { running: true, ..u };
        assert_eq!(p.after(ur), Some(RUNNING));
        assert_eq!(p.after(ur), Some(RUNNING));
        // Nothing unacknowledged any more: the count starts again.
        assert_eq!(p.after(NONE), None);
        assert_eq!(p.after(u), Some(FAST));
    }

    #[test]
    fn an_unacknowledged_placement_beside_running_ones_is_fast_first() {
        let mut p = FollowPace::default();
        let ur = Hints {
            unacked: true,
            running: true,
            ..NONE
        };
        assert_eq!(p.after(ur), Some(FAST));
    }

    #[test]
    fn nothing_to_follow_is_the_heartbeat() {
        let mut p = FollowPace::default();
        assert_eq!(p.after(NONE), None);
    }

    #[test]
    fn a_queued_task_alone_is_fast_for_a_while_and_then_the_heartbeat() {
        let mut p = FollowPace::default();
        let q = Hints {
            queued: true,
            ..NONE
        };
        for _ in 0..QUEUE_ONLY_FAST_TICKS {
            assert_eq!(p.after(q), Some(FAST));
        }
        assert_eq!(p.after(q), None);
        assert_eq!(p.after(q), None);
        // A tick with nothing queued starts the count again.
        assert_eq!(p.after(NONE), None);
        assert_eq!(p.after(q), Some(FAST));
    }

    #[test]
    fn live_work_starts_the_queue_count_again() {
        let mut p = FollowPace::default();
        let q = Hints {
            queued: true,
            ..NONE
        };
        for _ in 0..QUEUE_ONLY_FAST_TICKS + 1 {
            p.after(q);
        }
        assert_eq!(p.after(q), None);
        let run = Hints {
            running: true,
            ..NONE
        };
        assert_eq!(p.after(run), Some(RUNNING));
        assert_eq!(p.after(q), Some(FAST));
        for _ in 0..QUEUE_ONLY_FAST_TICKS {
            p.after(q);
        }
        let prep = Hints {
            preparing: true,
            ..NONE
        };
        assert_eq!(p.after(q), None);
        assert_eq!(p.after(prep), Some(FAST));
        assert_eq!(p.after(q), Some(FAST));
    }

    #[test]
    fn the_sooner_of_two_waits() {
        let (a, b) = (Some(FAST), Some(RUNNING));
        assert_eq!(sooner(a, b), a);
        assert_eq!(sooner(b, a), a);
        assert_eq!(sooner(a, None), a);
        assert_eq!(sooner(None, b), b);
        assert_eq!(sooner(None, None), None);
    }

    #[test]
    fn a_report_inside_the_window_is_kept() {
        assert_eq!(clamp_receipt(Some(150), 100, 200), 150);
        assert_eq!(clamp_receipt(Some(100), 100, 200), 100);
        assert_eq!(clamp_receipt(Some(200), 100, 200), 200);
    }

    #[test]
    fn a_report_outside_the_window_is_pulled_in() {
        assert_eq!(clamp_receipt(Some(50), 100, 200), 100);
        assert_eq!(clamp_receipt(Some(900), 100, 200), 200);
    }

    #[test]
    fn no_report_is_now_and_a_floor_in_the_future_gives_way() {
        assert_eq!(clamp_receipt(None, 100, 200), 200);
        assert_eq!(clamp_receipt(Some(150), 300, 200), 200);
        assert_eq!(clamp_receipt(Some(10), 300, 200), 200);
    }

    #[test]
    fn edges_take_the_time_of_the_next_reported_one() {
        let times = edge_times(&[None, Some(150), None], 100, 200);
        assert_eq!(times, [150, 150, 200]);
    }

    #[test]
    fn edges_never_go_back_and_stay_in_the_window() {
        let times = edge_times(&[Some(180), Some(120), Some(900)], 100, 200);
        assert_eq!(times, [180, 180, 200]);
        let times = edge_times(&[Some(1), Some(2)], 100, 200);
        assert_eq!(times, [100, 100]);
        assert_eq!(edge_times(&[], 100, 200), Vec::<u64>::new());
        assert_eq!(edge_times(&[Some(5)], 300, 200), [200]);
    }

    #[test]
    fn an_edge_with_its_own_time_keeps_it_over_a_later_one() {
        // An edge looks at the next reported time from itself on: itself.
        let times = edge_times(&[Some(120), Some(150)], 100, 200);
        assert_eq!(times, [120, 150]);
    }
}
