//! Whether a running command has stopped making progress (spec 12, stalled commands).
//!
//! The supervisor looks at the command now and then: how many bytes of
//! output its spool took (both streams, those dropped over the cap
//! included) and how much CPU time each process of its tree has used. The
//! command makes progress when it wrote a byte, or when its tree used at
//! least [`cpu_threshold_ms`] of CPU since its last progress. It is stalled
//! once it went [`STALL_WINDOW_MS`] without progress. This is only reported:
//! nothing is stopped or cancelled for it.
//!
//! Everything here is a decision from samples; reading the processes and
//! the spool, and the clock, belong to the caller.

use std::collections::BTreeMap;

/// How long a command may go without output and without CPU before it is
/// called stalled.
pub const STALL_WINDOW_MS: u64 = 10 * 60 * 1000;

/// The CPU time its tree must use, without output, to count as progress,
/// for a window of [`STALL_WINDOW_MS`].
pub const CPU_THRESHOLD_MS: u64 = 1_000;

/// The CPU time the tree must use in a window of `window_ms`: the same share
/// of the window as [`CPU_THRESHOLD_MS`] is of [`STALL_WINDOW_MS`], so a
/// shorter window (tests set one) does not ask for a larger share of a core.
/// At least 1 ms.
pub fn cpu_threshold_ms(window_ms: u64) -> u64 {
    let scaled = u128::from(CPU_THRESHOLD_MS) * u128::from(window_ms) / u128::from(STALL_WINDOW_MS);
    u64::try_from(scaled).unwrap_or(u64::MAX).max(1)
}

/// How many samples are taken in one window.
pub const SAMPLES_PER_WINDOW: u64 = 20;

/// The kind of the event that records a change: payload
/// `{"stalled_since_ms": <ms> | null}` (the worker's wall clock; on the
/// coordinator, its own, with `worker_id`).
pub const STALL_EVENT: &str = "attempt_stall";

/// A later stall reported with a start this much after the recorded one is
/// another stall, not the same one seen with another delay.
pub const EPISODE_TOLERANCE_MS: u64 = 60_000;

/// A look that comes this many sampling intervals after the one before it
/// did not watch the time between (the machine slept, or the supervisor
/// was held up): that time is not counted against the command.
pub const GAP_SAMPLES: u64 = 5;

/// How often the command is sampled for a window of `window_ms`.
pub fn sample_every_ms(window_ms: u64) -> u64 {
    (window_ms / SAMPLES_PER_WINDOW).max(1)
}

/// A process of the command's tree: its PID and start time.
pub type ProcessKey = (u32, u64);

/// One look at the command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sample {
    /// When it was taken, on a monotonic clock (ms).
    pub at_ms: u64,
    /// The output bytes taken so far, stored and dropped, both streams.
    pub output_bytes: u64,
    /// The CPU time (ms) each process of the tree used so far; `None` when
    /// it could not be read, which never makes a command stalled.
    pub cpu: Option<BTreeMap<ProcessKey, u64>>,
}

/// A change of the command's state that is to be recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    /// No progress since `since_ms` (the sample clock), for a whole window.
    Stalled { since_ms: u64 },
    /// Progress after a stall.
    Resumed,
}

/// The CPU used between two looks: what each process seen both times added,
/// and all of what a new process used. A process that ended takes its time
/// with it, so a total that went down is not read as negative.
pub fn cpu_growth(before: &BTreeMap<ProcessKey, u64>, now: &BTreeMap<ProcessKey, u64>) -> u64 {
    now.iter()
        .map(|(key, &used)| match before.get(key) {
            Some(&was) => used.saturating_sub(was),
            None => used,
        })
        .fold(0u64, u64::saturating_add)
}

/// The progress of one running command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    window_ms: u64,
    /// The last progress, on the sample clock.
    last_ms: u64,
    /// The look before this one, on the sample clock.
    seen_ms: u64,
    output_bytes: u64,
    cpu: BTreeMap<ProcessKey, u64>,
    /// CPU used since the last progress.
    grown_ms: u64,
    stalled: bool,
}

impl Progress {
    /// Start from the first look: the command counts as progressing then.
    pub fn new(window_ms: u64, first: &Sample) -> Progress {
        Progress {
            window_ms,
            last_ms: first.at_ms,
            seen_ms: first.at_ms,
            output_bytes: first.output_bytes,
            cpu: first.cpu.clone().unwrap_or_default(),
            grown_ms: 0,
            stalled: false,
        }
    }

    /// Whether the command is stalled now.
    pub fn stalled(&self) -> bool {
        self.stalled
    }

    /// Take in a later look; what changed, if anything.
    pub fn observe(&mut self, s: &Sample) -> Option<Change> {
        let wrote = s.output_bytes > self.output_bytes;
        self.output_bytes = self.output_bytes.max(s.output_bytes);
        let unknown = match &s.cpu {
            Some(cpu) => {
                self.grown_ms = self.grown_ms.saturating_add(cpu_growth(&self.cpu, cpu));
                self.cpu = cpu.clone();
                false
            }
            None => true,
        };
        let gap = s.at_ms.saturating_sub(self.seen_ms)
            > sample_every_ms(self.window_ms).saturating_mul(GAP_SAMPLES);
        self.seen_ms = self.seen_ms.max(s.at_ms);
        if gap && !self.stalled {
            // Nothing was seen in between: the window starts again here
            // rather than counting time nobody watched (a monotonic clock
            // goes on while the machine sleeps).
            self.last_ms = self.last_ms.max(s.at_ms);
            self.grown_ms = 0;
        }
        if wrote || unknown || self.grown_ms >= cpu_threshold_ms(self.window_ms) {
            self.last_ms = self.last_ms.max(s.at_ms);
            self.grown_ms = 0;
            return std::mem::replace(&mut self.stalled, false).then_some(Change::Resumed);
        }
        if !self.stalled && s.at_ms.saturating_sub(self.last_ms) >= self.window_ms {
            self.stalled = true;
            return Some(Change::Stalled {
                since_ms: self.last_ms,
            });
        }
        None
    }
}

/// The change still to be written once `new` follows the unwritten
/// `pending`: a stall that ends before it was written leaves nothing to
/// write, and a later change replaces an earlier one.
pub fn merge_pending(pending: Option<Change>, new: Change) -> Option<Change> {
    match (pending, new) {
        (Some(Change::Stalled { .. }), Change::Resumed) => None,
        (_, new) => Some(new),
    }
}

/// What the coordinator records when a worker reports `reported` (the start
/// of the stall on the coordinator's clock, or none) and the last record
/// says `last` (`None` when there is none): the new value, or `None` when
/// nothing is to be recorded. The same stall reported again with another
/// delay is not recorded again.
pub fn coordinator_change(last: Option<Option<u64>>, reported: Option<u64>) -> Option<Option<u64>> {
    match (last.flatten(), reported) {
        (None, Some(since)) => Some(Some(since)),
        (Some(_), None) => Some(None),
        (Some(was), Some(since)) if since > was.saturating_add(EPISODE_TOLERANCE_MS) => {
            Some(Some(since))
        }
        _ => None,
    }
}

/// How long the attempt has been stalled at `now_ms`, by the last record of
/// its worker (`since`), when it is still running.
pub fn stalled_for(since: Option<u64>, terminal: bool, now_ms: u64) -> Option<u64> {
    since
        .filter(|_| !terminal)
        .map(|since| now_ms.saturating_sub(since))
}

#[cfg(test)]
mod tests {
    use super::*;

    const W: u64 = 600_000;
    const T: u64 = CPU_THRESHOLD_MS;

    fn s(at_ms: u64, output_bytes: u64, cpu: &[(u32, u64)]) -> Sample {
        Sample {
            at_ms,
            output_bytes,
            cpu: Some(cpu.iter().map(|&(pid, ms)| ((pid, 1), ms)).collect()),
        }
    }

    /// The sampling interval of `W`, checked first: the loops below step by
    /// it and would never end on an interval of zero.
    fn every() -> u64 {
        let every = sample_every_ms(W);
        assert_eq!(every, 30_000);
        every
    }

    /// Look every sampling interval after `from` up to `to` (and at `to`),
    /// with the same output and CPU: the changes, with when they were seen.
    fn walk(
        p: &mut Progress,
        from: u64,
        to: u64,
        out: u64,
        cpu: &[(u32, u64)],
    ) -> Vec<(u64, Change)> {
        let every = every();
        let (mut at, mut seen) = (from, Vec::new());
        while at < to {
            at = (at + every).min(to);
            if let Some(c) = p.observe(&s(at, out, cpu)) {
                seen.push((at, c));
            }
        }
        seen
    }

    #[test]
    fn the_constants_are_ten_minutes_one_second_and_twenty_samples() {
        assert_eq!(STALL_WINDOW_MS, 600_000);
        assert_eq!(CPU_THRESHOLD_MS, 1_000);
        assert_eq!(sample_every_ms(STALL_WINDOW_MS), 30_000);
        assert_eq!(cpu_threshold_ms(STALL_WINDOW_MS), CPU_THRESHOLD_MS);
        // The same share of a core at any window; never zero.
        assert_eq!(cpu_threshold_ms(2 * STALL_WINDOW_MS), 2 * CPU_THRESHOLD_MS);
        assert_eq!(cpu_threshold_ms(2_000), 3);
        assert_eq!(cpu_threshold_ms(0), 1);
        assert!(cpu_threshold_ms(u64::MAX) > CPU_THRESHOLD_MS);
        assert_eq!(sample_every_ms(10), 1);
        assert_eq!(sample_every_ms(0), 1);
    }

    #[test]
    fn silent_and_idle_for_a_whole_window_is_a_stall_said_once() {
        let mut p = Progress::new(W, &s(1_000, 5, &[(10, 50)]));
        assert_eq!(walk(&mut p, 1_000, W, 5, &[(10, 50)]), vec![]);
        assert!(!p.stalled());
        assert_eq!(
            walk(&mut p, W, 1_000 + W, 5, &[(10, 50)]),
            vec![(1_000 + W, Change::Stalled { since_ms: 1_000 })]
        );
        assert!(p.stalled());
        assert_eq!(
            walk(&mut p, 1_000 + W, 1_000 + 3 * W, 5, &[(10, 50)]),
            vec![]
        );
    }

    #[test]
    fn output_alone_is_progress() {
        let mut p = Progress::new(W, &s(0, 0, &[(10, 0)]));
        assert_eq!(walk(&mut p, 0, W / 2, 0, &[(10, 0)]), vec![]);
        assert_eq!(p.observe(&s(W / 2 + 1, 1, &[(10, 0)])), None);
        // The window counts from the byte.
        assert_eq!(
            walk(&mut p, W / 2 + 1, W / 2 + 1 + W, 1, &[(10, 0)]),
            vec![(
                W / 2 + 1 + W,
                Change::Stalled {
                    since_ms: W / 2 + 1
                }
            )]
        );
    }

    #[test]
    fn cpu_alone_is_progress_from_the_threshold_on() {
        let mut p = Progress::new(W, &s(0, 0, &[(10, 0)]));
        // Just under the threshold over the window: no progress.
        assert_eq!(
            walk(&mut p, 0, W, 0, &[(10, T - 1)]),
            vec![(W, Change::Stalled { since_ms: 0 })]
        );
        // Reaching it is.
        assert_eq!(p.observe(&s(W + 1, 0, &[(10, T)])), Some(Change::Resumed));
        assert!(!p.stalled());
    }

    #[test]
    fn a_short_window_asks_for_the_same_share_of_a_core() {
        // A 2 s window (tests use one) needs 3 ms, not the production 1 s.
        let w = 2_000;
        let t = cpu_threshold_ms(w);
        let mut p = Progress::new(w, &s(0, 0, &[(10, 0)]));
        let every = sample_every_ms(w);
        let mut seen = Vec::new();
        for at in (every..=w).step_by(usize::try_from(every).unwrap()) {
            seen.extend(p.observe(&s(at, 0, &[(10, t - 1)])).map(|c| (at, c)));
        }
        assert_eq!(seen, vec![(w, Change::Stalled { since_ms: 0 })]);
        assert_eq!(p.observe(&s(w + 1, 0, &[(10, t)])), Some(Change::Resumed));
    }

    #[test]
    fn cpu_used_since_the_last_progress_adds_up_across_samples() {
        let mut p = Progress::new(W, &s(0, 0, &[(10, 0)]));
        assert_eq!(p.observe(&s(10, 0, &[(10, 600)])), None);
        assert_eq!(p.observe(&s(20, 0, &[(10, 1_000)])), None);
        // The window restarted at 20: not stalled at W.
        assert_eq!(walk(&mut p, 20, W, 0, &[(10, 1_000)]), vec![]);
        assert_eq!(
            walk(&mut p, W, W + 20, 0, &[(10, 1_000)]),
            vec![(W + 20, Change::Stalled { since_ms: 20 })]
        );
    }

    #[test]
    fn both_at_once_resume_a_stall_once() {
        let mut p = Progress::new(W, &s(0, 0, &[]));
        assert_eq!(
            walk(&mut p, 0, W, 0, &[]),
            vec![(W, Change::Stalled { since_ms: 0 })]
        );
        assert_eq!(
            p.observe(&s(W + 1, 9, &[(11, 5_000)])),
            Some(Change::Resumed)
        );
        assert_eq!(p.observe(&s(W + 2, 10, &[(11, 9_000)])), None);
        assert_eq!(
            walk(&mut p, W + 2, 2 * W + 2, 10, &[(11, 9_000)]),
            vec![(2 * W + 2, Change::Stalled { since_ms: W + 2 })]
        );
    }

    #[test]
    fn an_unreadable_tree_never_makes_a_stall_and_ends_one() {
        let unread = |at_ms| Sample {
            at_ms,
            output_bytes: 0,
            cpu: None,
        };
        let mut p = Progress::new(W, &unread(0));
        let mut at = 0;
        while at < 5 * W {
            at += every();
            assert_eq!(p.observe(&unread(at)), None);
        }
        let mut p = Progress::new(W, &s(0, 0, &[]));
        assert_eq!(
            walk(&mut p, 0, W, 0, &[]),
            vec![(W, Change::Stalled { since_ms: 0 })]
        );
        assert_eq!(p.observe(&unread(W + 1)), Some(Change::Resumed));
    }

    #[test]
    fn a_process_that_ended_does_not_take_back_cpu() {
        let before: BTreeMap<_, _> = [((1, 1), 500), ((2, 1), 700)].into();
        let now: BTreeMap<_, _> = [((1, 1), 600)].into();
        assert_eq!(cpu_growth(&before, &now), 100);
        // A new process counts with what it used; a reused PID is new.
        let now: BTreeMap<_, _> = [((1, 1), 500), ((2, 2), 30), ((3, 1), 40)].into();
        assert_eq!(cpu_growth(&before, &now), 70);
        let mut p = Progress::new(W, &s(0, 0, &[(1, 5_000), (2, 5_000)]));
        assert_eq!(p.observe(&s(10, 0, &[(1, 5_000)])), None);
        assert_eq!(
            walk(&mut p, 10, W, 0, &[(1, 5_000)]),
            vec![(W, Change::Stalled { since_ms: 0 })]
        );
    }

    #[test]
    fn fewer_bytes_than_before_are_not_progress() {
        let mut p = Progress::new(W, &s(0, 10, &[]));
        assert_eq!(p.observe(&s(1, 3, &[])), None);
        assert_eq!(p.observe(&s(5, 10, &[])), None);
        assert_eq!(
            walk(&mut p, 5, W, 10, &[]),
            vec![(W, Change::Stalled { since_ms: 0 })]
        );
    }

    #[test]
    fn a_clock_that_goes_back_does_not_move_the_last_progress_back() {
        let mut p = Progress::new(W, &s(100, 0, &[]));
        assert_eq!(p.observe(&s(50, 1, &[])), None);
        assert_eq!(walk(&mut p, 100, W + 99, 1, &[]), vec![]);
        assert_eq!(
            p.observe(&s(W + 100, 1, &[])),
            Some(Change::Stalled { since_ms: 100 })
        );
        // The gap is measured from the latest look, not from one that came
        // back in time.
        let mut p = Progress::new(W, &s(1_000, 0, &[]));
        assert_eq!(p.observe(&s(0, 0, &[])), None);
        let next = every() * GAP_SAMPLES + 500;
        assert_eq!(p.observe(&s(next, 0, &[])), None);
        assert_eq!(
            walk(&mut p, next, 1_000 + W, 0, &[]),
            vec![(1_000 + W, Change::Stalled { since_ms: 1_000 })]
        );
    }

    #[test]
    fn time_nobody_watched_is_not_counted_against_the_command() {
        let every = every();
        let mut p = Progress::new(W, &s(0, 0, &[]));
        assert_eq!(walk(&mut p, 0, W / 2, 0, &[]), vec![]);
        // The machine slept for an hour: the window starts again on waking.
        let woke = W / 2 + 3_600_000;
        assert_eq!(p.observe(&s(woke, 0, &[])), None);
        assert_eq!(walk(&mut p, woke, woke + W - 1, 0, &[]), vec![]);
        assert_eq!(
            walk(&mut p, woke + W - 1, woke + W, 0, &[]),
            vec![(woke + W, Change::Stalled { since_ms: woke })]
        );
        // Exactly GAP_SAMPLES intervals apart is still watching.
        let mut p = Progress::new(W, &s(0, 0, &[]));
        let mut at = 0;
        while at + every * GAP_SAMPLES < W {
            at += every * GAP_SAMPLES;
            assert_eq!(p.observe(&s(at, 0, &[])), None);
        }
        assert_eq!(
            p.observe(&s(at + every * GAP_SAMPLES, 0, &[])),
            Some(Change::Stalled { since_ms: 0 })
        );
        // One more than that is not.
        let mut p = Progress::new(W, &s(0, 0, &[]));
        let late = every * GAP_SAMPLES + 1;
        assert_eq!(p.observe(&s(late, 0, &[])), None);
        assert_eq!(
            walk(&mut p, late, late + W, 0, &[]),
            vec![(late + W, Change::Stalled { since_ms: late })]
        );
    }

    #[test]
    fn a_gap_does_not_end_a_stall_that_was_already_said() {
        let mut p = Progress::new(W, &s(0, 0, &[]));
        assert_eq!(
            walk(&mut p, 0, W, 0, &[]),
            vec![(W, Change::Stalled { since_ms: 0 })]
        );
        assert_eq!(p.observe(&s(11 * W, 0, &[])), None);
        assert!(p.stalled());
        assert_eq!(p.observe(&s(11 * W + 1, 1, &[])), Some(Change::Resumed));
    }

    #[test]
    fn an_unwritten_stall_that_ended_leaves_nothing_to_write() {
        let stalled = Change::Stalled { since_ms: 3 };
        assert_eq!(merge_pending(None, stalled), Some(stalled));
        assert_eq!(merge_pending(None, Change::Resumed), Some(Change::Resumed));
        assert_eq!(merge_pending(Some(stalled), Change::Resumed), None);
        assert_eq!(merge_pending(Some(Change::Resumed), stalled), Some(stalled));
    }

    #[test]
    fn the_coordinator_records_each_change_and_each_new_stall_once() {
        assert_eq!(coordinator_change(None, None), None);
        assert_eq!(coordinator_change(Some(None), None), None);
        assert_eq!(coordinator_change(None, Some(7)), Some(Some(7)));
        assert_eq!(coordinator_change(Some(None), Some(7)), Some(Some(7)));
        assert_eq!(coordinator_change(Some(Some(7)), None), Some(None));
        // The same stall, seen later or earlier by a little.
        assert_eq!(coordinator_change(Some(Some(7)), Some(9)), None);
        assert_eq!(coordinator_change(Some(Some(7)), Some(3)), None);
        assert_eq!(
            coordinator_change(Some(Some(7)), Some(7 + EPISODE_TOLERANCE_MS)),
            None
        );
        assert_eq!(
            coordinator_change(Some(Some(7)), Some(8 + EPISODE_TOLERANCE_MS)),
            Some(Some(8 + EPISODE_TOLERANCE_MS))
        );
        assert_eq!(
            coordinator_change(Some(Some(u64::MAX)), Some(u64::MAX)),
            None
        );
    }

    #[test]
    fn only_a_running_attempt_is_reported_stalled() {
        assert_eq!(stalled_for(None, false, 10), None);
        assert_eq!(stalled_for(Some(4), true, 10), None);
        assert_eq!(stalled_for(Some(4), false, 10), Some(6));
        // A clock that went back reports zero, not a wrap.
        assert_eq!(stalled_for(Some(40), false, 10), Some(0));
    }
}
