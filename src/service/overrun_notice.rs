//! A running CI job that takes far longer than its earlier successful runs
//! (spec 12, unusually slow commands): what counts as unusually slow, and
//! what `belt ci`, `belt exec` and `belt wait` say of it — once per attempt.
//!
//! The stall notice ([`super::stall_notice`]) catches a command that does
//! nothing; this catches one that is busy but slow (a busy loop, a test that
//! retries forever). A job with too little history is never said slow: the
//! stall notice still covers it. Nothing is stopped for it.

use super::stall_notice::{named, span};
use crate::ids::TaskId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The fewest earlier successful runs a job needs to be said slow. With
/// fewer than ten, the 90th percentile by nearest rank is the slowest of
/// them, so one or two runs would let a single fast one (a warm cache, an
/// early exit) set the bar; three make the bar the slowest of several.
pub const MIN_SAMPLES: usize = 3;

/// How many times its usual (90th percentile) duration a running attempt
/// must have taken to be said slow.
pub const FACTOR: u64 = 2;

/// How much longer than its usual duration a running attempt must at least
/// have taken to be said slow, whatever [`FACTOR`] says. The times are
/// those at which the coordinator saw the command running and ended (at
/// each status poll, 5 s by default), so a job shorter than a poll measures
/// 0 and one of a few seconds is rounded to polls: twice that is no bar.
/// A minute is many polls, and less extra time than that is not worth a
/// notice anyway.
pub const MIN_EXCESS_MS: u64 = 60_000;

/// A running attempt that has taken longer than [`threshold`] of the usual
/// duration of its job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Overrun {
    /// How long the attempt has run, from when its command started.
    pub elapsed_ms: u64,
    /// The 90th percentile of the earlier successful runs of the job.
    pub usual_p90_ms: u64,
    /// How many earlier successful runs that is of.
    pub samples: u64,
}

/// The 90th percentile of `samples` by nearest rank, or `None` with fewer
/// than [`MIN_SAMPLES`].
pub fn usual_p90(samples: &[u64]) -> Option<u64> {
    if samples.len() < MIN_SAMPLES {
        return None;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    // The smallest rank (1-based) with at least 90% of the samples at or below it.
    let rank = (sorted.len() * 9).div_ceil(10);
    Some(sorted[rank - 1])
}

/// How long an attempt of a job whose usual duration is `usual_ms` may run
/// before it is said slow: [`FACTOR`] times that, and at least
/// [`MIN_EXCESS_MS`] more than that.
pub fn threshold(usual_ms: u64) -> u64 {
    usual_ms
        .saturating_mul(FACTOR)
        .max(usual_ms.saturating_add(MIN_EXCESS_MS))
}

/// Whether an attempt whose command started at `started_ms` runs unusually long at
/// `now_ms`, given the durations of the earlier successful runs of its job:
/// longer than the [`threshold`] of their 90th percentile.
pub fn overrun(started_ms: u64, now_ms: u64, samples: &[u64]) -> Option<Overrun> {
    let usual_p90_ms = usual_p90(samples)?;
    let elapsed_ms = now_ms.saturating_sub(started_ms);
    (elapsed_ms > threshold(usual_p90_ms)).then_some(Overrun {
        elapsed_ms,
        usual_p90_ms,
        samples: samples.len() as u64,
    })
}

/// One task as the reader sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Watched<'a> {
    pub task_id: &'a TaskId,
    /// The task of the plan it is, when there is one.
    pub name: Option<&'a str>,
    /// Its current attempt, when it has one.
    pub attempt_id: Option<&'a str>,
    /// Its current attempt runs unusually long.
    pub overrun: Option<Overrun>,
    /// Its current attempt ended.
    pub ended: bool,
}

/// The lines to print now, each with `prefix` (`belt ci`), for `tasks`:
/// one for each attempt that runs unusually long, the first time it is seen
/// so. `said` is the attempt said slow, by task; a task that ended is
/// forgotten without a word, and a later attempt of it is said again.
pub fn overrun_notices(
    prefix: &str,
    said: &mut BTreeMap<TaskId, String>,
    tasks: &[Watched],
) -> Vec<String> {
    let mut lines = Vec::new();
    for task in tasks {
        if task.ended {
            said.remove(task.task_id);
            continue;
        }
        let (Some(o), Some(attempt)) = (task.overrun, task.attempt_id) else {
            continue;
        };
        if said.get(task.task_id).is_some_and(|a| a == attempt) {
            continue;
        }
        lines.push(format!(
            "{prefix}: {} is unusually slow: running for {}, usually done in {} (p90 of {} successful runs)",
            named(task.task_id, task.name),
            span(o.elapsed_ms),
            span(o.usual_p90_ms),
            o.samples
        ));
        said.insert(task.task_id.clone(), attempt.to_owned());
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: u64 = 60_000;

    #[test]
    fn too_few_samples_have_no_usual_duration() {
        assert_eq!(usual_p90(&[]), None);
        assert_eq!(usual_p90(&[5 * MIN, 6 * MIN]), None);
        // From the minimum on, below ten samples, it is the slowest.
        assert_eq!(usual_p90(&[7, 3, 5]), Some(7));
        assert_eq!(usual_p90(&[9, 1, 2, 3, 4, 5, 6, 7, 8]), Some(9));
    }

    #[test]
    fn the_usual_duration_is_the_90th_percentile_by_nearest_rank() {
        // Ten samples: the ninth smallest, not the slowest.
        assert_eq!(usual_p90(&[10, 1, 2, 3, 4, 5, 6, 7, 8, 9]), Some(9));
        // Eleven: rank ceil(9.9) = 10.
        assert_eq!(usual_p90(&[11, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]), Some(10));
        // Twenty: rank 18, whatever the order.
        let twenty: Vec<u64> = (1..=20).rev().collect();
        assert_eq!(usual_p90(&twenty), Some(18));
    }

    #[test]
    fn an_attempt_is_slow_only_past_twice_the_usual_duration() {
        let samples = [4 * MIN, 5 * MIN, 3 * MIN];
        let start = 1_000_000;
        assert_eq!(overrun(start, start + 10 * MIN, &samples), None);
        assert_eq!(
            overrun(start, start + 10 * MIN + 1, &samples),
            Some(Overrun {
                elapsed_ms: 10 * MIN + 1,
                usual_p90_ms: 5 * MIN,
                samples: 3
            })
        );
        // Not without enough history, however long it runs.
        assert_eq!(overrun(start, start + 1000 * MIN, &samples[..2]), None);
        // A clock behind the start is no time at all.
        assert_eq!(overrun(start, 0, &[0, 0, 0]), None);
        // A bar too large to double does not wrap.
        assert_eq!(overrun(0, u64::MAX, &[u64::MAX; 3]), None);
    }

    #[test]
    fn a_short_or_unmeasured_job_needs_a_minute_more_than_usual() {
        // Shorter than a poll: measured as nothing.
        assert_eq!(threshold(0), MIN_EXCESS_MS);
        assert_eq!(overrun(0, 60_000, &[0, 0, 0]), None);
        assert_eq!(
            overrun(0, 60_001, &[0, 0, 0]),
            Some(Overrun {
                elapsed_ms: 60_001,
                usual_p90_ms: 0,
                samples: 3
            })
        );
        // Ten seconds: a minute more, not twice.
        assert_eq!(threshold(10_000), 70_000);
        assert_eq!(overrun(0, 70_000, &[10_000; 3]), None);
        assert!(overrun(0, 70_001, &[10_000; 3]).is_some());
        // From a minute on, twice is the larger.
        assert_eq!(threshold(60_000), 120_000);
        assert_eq!(threshold(5 * MIN), 10 * MIN);
        assert_eq!(threshold(u64::MAX), u64::MAX);
    }

    #[test]
    fn an_overrun_reads_and_writes_as_json() {
        let o = Overrun {
            elapsed_ms: 1,
            usual_p90_ms: 2,
            samples: 3,
        };
        let json = serde_json::to_value(o).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"elapsed_ms": 1, "usual_p90_ms": 2, "samples": 3})
        );
        assert_eq!(serde_json::from_value::<Overrun>(json).unwrap(), o);
    }

    fn slow(minutes: u64) -> Option<Overrun> {
        Some(Overrun {
            elapsed_ms: minutes * MIN,
            usual_p90_ms: 10 * MIN,
            samples: 12,
        })
    }

    fn t<'a>(id: &'a TaskId, attempt: &'a str, overrun: Option<Overrun>) -> Watched<'a> {
        Watched {
            task_id: id,
            name: Some("ci::test"),
            attempt_id: Some(attempt),
            overrun,
            ended: false,
        }
    }

    #[test]
    fn a_slow_attempt_is_said_once_with_its_time_and_the_usual_one() {
        let id = TaskId::generate();
        let mut said = BTreeMap::new();
        assert!(overrun_notices("belt ci", &mut said, &[t(&id, "a1", None)]).is_empty());
        assert_eq!(
            overrun_notices("belt ci", &mut said, &[t(&id, "a1", slow(21))]),
            vec![format!(
                "belt ci: ci::test ({id}) is unusually slow: running for 21 min, usually done in 10 min (p90 of 12 successful runs)"
            )]
        );
        // Never again for the same attempt.
        for minutes in [22, 90] {
            assert!(
                overrun_notices("belt ci", &mut said, &[t(&id, "a1", slow(minutes))]).is_empty()
            );
        }
        // A later attempt of the task is said again.
        assert_eq!(
            overrun_notices("belt wait", &mut said, &[t(&id, "a2", slow(25))]).len(),
            1
        );
        assert_eq!(said.get(&id).map(String::as_str), Some("a2"));
    }

    #[test]
    fn a_task_that_ended_is_forgotten_silently() {
        let (a, b) = (TaskId::generate(), TaskId::generate());
        let mut said = BTreeMap::new();
        overrun_notices("belt ci", &mut said, &[t(&a, "a1", slow(30))]);
        let ended = Watched {
            ended: true,
            ..t(&a, "a1", slow(31))
        };
        let never = Watched {
            ended: true,
            ..t(&b, "b1", slow(31))
        };
        assert!(overrun_notices("belt ci", &mut said, &[ended, never]).is_empty());
        assert!(said.is_empty());
    }

    #[test]
    fn a_task_without_an_attempt_or_a_name_is_handled() {
        let id = TaskId::generate();
        let mut said = BTreeMap::new();
        let unplaced = Watched {
            attempt_id: None,
            ..t(&id, "a1", slow(30))
        };
        assert!(overrun_notices("belt exec", &mut said, &[unplaced]).is_empty());
        let unnamed = Watched {
            name: None,
            ..t(&id, "a1", slow(150))
        };
        assert_eq!(
            overrun_notices("belt exec", &mut said, &[unnamed]),
            vec![format!(
                "belt exec: task {id} is unusually slow: running for 2 h 30 min, usually done in 10 min (p90 of 12 successful runs)"
            )]
        );
    }
}
