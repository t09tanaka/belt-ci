//! Whether a running command has stopped making progress (spec 12, stalled commands).
//!
//! The supervisor looks at the command now and then: how many bytes of
//! output its spool took (both streams, those dropped over the cap
//! included) and how much CPU time each process of its tree has used. The
//! command makes progress when it wrote a byte, or when its tree used at
//! least [`CPU_THRESHOLD_MS`] of CPU since its last progress. It is stalled
//! once it went [`STALL_WINDOW_MS`] without progress. This is only reported:
//! nothing is stopped or cancelled for it.
//!
//! Everything here is a decision from samples; reading the processes and
//! the spool, and the clock, belong to the caller.

use std::collections::BTreeMap;

/// How long a command may go without output and without CPU before it is
/// called stalled.
pub const STALL_WINDOW_MS: u64 = 10 * 60 * 1000;

/// The CPU time its tree must use, without output, to count as progress.
pub const CPU_THRESHOLD_MS: u64 = 1_000;

/// How many samples are taken in one window.
pub const SAMPLES_PER_WINDOW: u64 = 20;

/// The kind of the event that records a change: payload
/// `{"stalled_since_ms": <ms> | null}` (the worker's wall clock; on the
/// coordinator, its own, with `worker_id`).
pub const STALL_EVENT: &str = "attempt_stall";

/// A later stall reported with a start this much after the recorded one is
/// another stall, not the same one seen with another delay.
pub const EPISODE_TOLERANCE_MS: u64 = 60_000;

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
        if wrote || unknown || self.grown_ms >= CPU_THRESHOLD_MS {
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

    fn s(at_ms: u64, output_bytes: u64, cpu: &[(u32, u64)]) -> Sample {
        Sample {
            at_ms,
            output_bytes,
            cpu: Some(cpu.iter().map(|&(pid, ms)| ((pid, 1), ms)).collect()),
        }
    }

    #[test]
    fn the_constants_are_ten_minutes_one_second_and_twenty_samples() {
        assert_eq!(STALL_WINDOW_MS, 600_000);
        assert_eq!(CPU_THRESHOLD_MS, 1_000);
        assert_eq!(sample_every_ms(STALL_WINDOW_MS), 30_000);
        assert_eq!(sample_every_ms(10), 1);
        assert_eq!(sample_every_ms(0), 1);
    }

    #[test]
    fn silent_and_idle_for_a_whole_window_is_a_stall_said_once() {
        let mut p = Progress::new(W, &s(1_000, 5, &[(10, 50)]));
        assert_eq!(p.observe(&s(1_000 + W - 1, 5, &[(10, 50)])), None);
        assert!(!p.stalled());
        assert_eq!(
            p.observe(&s(1_000 + W, 5, &[(10, 50)])),
            Some(Change::Stalled { since_ms: 1_000 })
        );
        assert!(p.stalled());
        assert_eq!(p.observe(&s(1_000 + 3 * W, 5, &[(10, 50)])), None);
    }

    #[test]
    fn output_alone_is_progress() {
        let mut p = Progress::new(W, &s(0, 0, &[(10, 0)]));
        assert_eq!(p.observe(&s(W - 1, 1, &[(10, 0)])), None);
        // The window counts from the byte.
        assert_eq!(p.observe(&s(2 * W - 2, 1, &[(10, 0)])), None);
        assert_eq!(
            p.observe(&s(2 * W - 1, 1, &[(10, 0)])),
            Some(Change::Stalled { since_ms: W - 1 })
        );
    }

    #[test]
    fn cpu_alone_is_progress_from_the_threshold_on() {
        let mut p = Progress::new(W, &s(0, 0, &[(10, 0)]));
        // Just under the threshold, spread over the window: no progress.
        assert_eq!(p.observe(&s(W / 2, 0, &[(10, CPU_THRESHOLD_MS - 1)])), None);
        assert_eq!(
            p.observe(&s(W, 0, &[(10, CPU_THRESHOLD_MS - 1)])),
            Some(Change::Stalled { since_ms: 0 })
        );
        // Reaching it is.
        assert_eq!(
            p.observe(&s(W + 1, 0, &[(10, CPU_THRESHOLD_MS)])),
            Some(Change::Resumed)
        );
        assert!(!p.stalled());
    }

    #[test]
    fn cpu_used_since_the_last_progress_adds_up_across_samples() {
        let mut p = Progress::new(W, &s(0, 0, &[(10, 0)]));
        assert_eq!(p.observe(&s(10, 0, &[(10, 600)])), None);
        assert_eq!(p.observe(&s(20, 0, &[(10, 1_000)])), None);
        // The window restarted at 20: not stalled at W.
        assert_eq!(p.observe(&s(W, 0, &[(10, 1_000)])), None);
        assert_eq!(
            p.observe(&s(W + 20, 0, &[(10, 1_000)])),
            Some(Change::Stalled { since_ms: 20 })
        );
    }

    #[test]
    fn both_at_once_resume_a_stall_once() {
        let mut p = Progress::new(W, &s(0, 0, &[]));
        assert_eq!(
            p.observe(&s(W, 0, &[])),
            Some(Change::Stalled { since_ms: 0 })
        );
        assert_eq!(
            p.observe(&s(W + 1, 9, &[(11, 5_000)])),
            Some(Change::Resumed)
        );
        assert_eq!(p.observe(&s(W + 2, 10, &[(11, 9_000)])), None);
        assert_eq!(
            p.observe(&s(2 * W + 2, 10, &[(11, 9_000)])),
            Some(Change::Stalled { since_ms: W + 2 })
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
        assert_eq!(p.observe(&unread(W)), None);
        assert_eq!(p.observe(&unread(5 * W)), None);
        let mut p = Progress::new(W, &s(0, 0, &[]));
        assert_eq!(
            p.observe(&s(W, 0, &[])),
            Some(Change::Stalled { since_ms: 0 })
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
            p.observe(&s(W, 0, &[(1, 5_000)])),
            Some(Change::Stalled { since_ms: 0 })
        );
    }

    #[test]
    fn fewer_bytes_than_before_are_not_progress() {
        let mut p = Progress::new(W, &s(0, 10, &[]));
        assert_eq!(p.observe(&s(1, 3, &[])), None);
        assert_eq!(p.observe(&s(5, 10, &[])), None);
        assert_eq!(
            p.observe(&s(W, 10, &[])),
            Some(Change::Stalled { since_ms: 0 })
        );
    }

    #[test]
    fn a_clock_that_goes_back_does_not_move_the_last_progress_back() {
        let mut p = Progress::new(W, &s(100, 0, &[]));
        assert_eq!(p.observe(&s(50, 1, &[])), None);
        assert_eq!(p.observe(&s(W + 99, 1, &[])), None);
        assert_eq!(
            p.observe(&s(W + 100, 1, &[])),
            Some(Change::Stalled { since_ms: 100 })
        );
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
