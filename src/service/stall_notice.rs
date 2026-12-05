//! What `belt ci`, `belt exec` and `belt wait` say about a task whose
//! command has made no progress (spec 12, stalled commands): once when it is seen stalled,
//! again every further [`REMIND_EVERY_MS`] with how long it has been, and
//! once when it makes progress again. A task that ended is forgotten
//! without a word.

use crate::ids::TaskId;
use std::collections::BTreeMap;

/// How often a stall is said again.
pub const REMIND_EVERY_MS: u64 = crate::supervisor::stall::STALL_WINDOW_MS;

/// One task as the reader sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Watched<'a> {
    pub task_id: &'a TaskId,
    /// The task of the plan it is, when there is one.
    pub name: Option<&'a str>,
    /// Since when (the reader's clock) and on which worker it is stalled.
    pub stalled: Option<(u64, &'a str)>,
    /// Its current attempt ended.
    pub ended: bool,
}

/// What was said of a stalled task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Said {
    since_ms: u64,
    /// The whole reminder periods it had been stalled when last said.
    periods: u64,
}

/// A duration as a person reads it: seconds under a minute, minutes under
/// two hours, then hours and minutes.
pub fn span(ms: u64) -> String {
    let secs = ms / 1000;
    match secs {
        0..60 => format!("{secs} s"),
        60..7200 => format!("{} min", secs / 60),
        _ if secs % 3600 / 60 == 0 => format!("{} h", secs / 3600),
        _ => format!("{} h {} min", secs / 3600, secs % 3600 / 60),
    }
}

/// `text` with terminal controls (and direction overrides) replaced: names
/// and worker IDs come from configuration.
fn plain(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_control()
                || matches!(c, '\u{2028}' | '\u{2029}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
            {
                '\u{fffd}'
            } else {
                c
            }
        })
        .collect()
}

fn who(task: &Watched) -> String {
    named(task.task_id, task.name)
}

/// A task as a notice names it: its name in the plan and its ID, or its ID.
pub(crate) fn named(task_id: &TaskId, name: Option<&str>) -> String {
    match name.map(plain) {
        Some(name) => format!("{name} ({task_id})"),
        None => format!("task {task_id}"),
    }
}

/// The lines to print now (`now_ms`, the reader's clock), each with
/// `prefix` (`belt ci`), for `tasks`; `said` is what was said, by task.
pub fn stall_notices(
    prefix: &str,
    said: &mut BTreeMap<TaskId, Said>,
    tasks: &[Watched],
    now_ms: u64,
) -> Vec<String> {
    let mut lines = Vec::new();
    for task in tasks {
        match (task.stalled.filter(|_| !task.ended), said.get(task.task_id)) {
            (Some((since_ms, worker)), before) => {
                let quiet = now_ms.saturating_sub(since_ms);
                let periods = quiet / REMIND_EVERY_MS;
                let worker = plain(worker);
                let line = match before {
                    Some(b) if b.since_ms == since_ms && periods <= b.periods => continue,
                    Some(b) if b.since_ms == since_ms => format!(
                        "{prefix}: {} has still made no progress, for {} now (no output, no CPU) on {worker}",
                        who(task),
                        span(quiet)
                    ),
                    _ => format!(
                        "{prefix}: {} has made no progress for {} (no output, no CPU) on {worker}",
                        who(task),
                        span(quiet)
                    ),
                };
                lines.push(line);
                // The first notice counts as the first period said, even when this
                // clock places the start a little later than the worker's: the
                // next one is a whole period away.
                let periods = if before.is_some_and(|b| b.since_ms == since_ms) {
                    periods
                } else {
                    periods.max(1)
                };
                said.insert(task.task_id.clone(), Said { since_ms, periods });
            }
            (None, Some(b)) => {
                if !task.ended {
                    lines.push(format!(
                        "{prefix}: {} is making progress again, after {} without",
                        who(task),
                        span(now_ms.saturating_sub(b.since_ms))
                    ));
                }
                said.remove(task.task_id);
            }
            (None, None) => {}
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: u64 = 60_000;

    fn t(id: &TaskId, stalled: Option<u64>, ended: bool) -> Watched<'_> {
        Watched {
            task_id: id,
            name: Some("ci::test"),
            stalled: stalled.map(|s| (s, "mini")),
            ended,
        }
    }

    #[test]
    fn a_span_reads_in_seconds_minutes_and_hours() {
        assert_eq!(span(0), "0 s");
        assert_eq!(span(59_999), "59 s");
        assert_eq!(span(60_000), "1 min");
        assert_eq!(span(10 * MIN + 59_000), "10 min");
        assert_eq!(span(119 * MIN), "119 min");
        assert_eq!(span(120 * MIN), "2 h");
        assert_eq!(span(125 * MIN), "2 h 5 min");
        // Under a minute past the hour still reads as whole hours.
        assert_eq!(span(120 * MIN + 59_000), "2 h");
        assert_eq!(span(121 * MIN), "2 h 1 min");
        assert_eq!(span(6 * 60 * MIN), "6 h");
    }

    #[test]
    fn a_stall_is_said_then_reminded_each_period_then_its_end_once() {
        let id = TaskId::generate();
        let mut said = BTreeMap::new();
        let since = 1_000_000;
        let first = stall_notices(
            "belt ci",
            &mut said,
            &[t(&id, Some(since), false)],
            since + 10 * MIN,
        );
        assert_eq!(
            first,
            vec![format!(
                "belt ci: ci::test ({id}) has made no progress for 10 min (no output, no CPU) on mini"
            )]
        );
        // Not again within the period.
        for at in [10 * MIN + 1, 20 * MIN - 1] {
            assert!(stall_notices(
                "belt ci",
                &mut said,
                &[t(&id, Some(since), false)],
                since + at
            )
            .is_empty());
        }
        let again = stall_notices(
            "belt ci",
            &mut said,
            &[t(&id, Some(since), false)],
            since + 20 * MIN,
        );
        assert_eq!(
            again,
            vec![format!(
                "belt ci: ci::test ({id}) has still made no progress, for 20 min now (no output, no CPU) on mini"
            )]
        );
        assert!(stall_notices(
            "belt ci",
            &mut said,
            &[t(&id, Some(since), false)],
            since + 29 * MIN
        )
        .is_empty());
        assert_eq!(
            stall_notices(
                "belt ci",
                &mut said,
                &[t(&id, Some(since), false)],
                since + 30 * MIN
            )
            .len(),
            1
        );
        let resumed = stall_notices(
            "belt ci",
            &mut said,
            &[t(&id, None, false)],
            since + 31 * MIN,
        );
        assert_eq!(
            resumed,
            vec![format!(
                "belt ci: ci::test ({id}) is making progress again, after 31 min without"
            )]
        );
        assert!(stall_notices(
            "belt ci",
            &mut said,
            &[t(&id, None, false)],
            since + 32 * MIN
        )
        .is_empty());
        assert!(said.is_empty());
    }

    #[test]
    fn a_stall_placed_a_little_late_on_this_clock_is_not_said_again_at_once() {
        let id = TaskId::generate();
        let mut said = BTreeMap::new();
        let since = 1_000_000;
        // The worker said 10 min; this clock makes it a little less.
        assert_eq!(
            stall_notices(
                "belt ci",
                &mut said,
                &[t(&id, Some(since), false)],
                since + 10 * MIN - 500
            )
            .len(),
            1
        );
        for at in [10 * MIN, 20 * MIN - 1] {
            assert!(stall_notices(
                "belt ci",
                &mut said,
                &[t(&id, Some(since), false)],
                since + at
            )
            .is_empty());
        }
        assert_eq!(
            stall_notices(
                "belt ci",
                &mut said,
                &[t(&id, Some(since), false)],
                since + 20 * MIN
            )
            .len(),
            1
        );
    }

    #[test]
    fn line_breaks_and_direction_overrides_in_a_name_are_not_printed() {
        let id = TaskId::generate();
        let mut said = BTreeMap::new();
        let task = Watched {
            task_id: &id,
            name: Some("a\u{2028}b\u{2029}c\u{202e}d\u{202a}e\u{2066}f\u{2069}g\u{200b}"),
            stalled: Some((0, "w\u{2067}")),
            ended: false,
        };
        let lines = stall_notices("belt ci", &mut said, &[task], 10 * MIN);
        let f = '\u{fffd}';
        assert_eq!(
            lines,
            vec![format!(
                "belt ci: a{f}b{f}c{f}d{f}e{f}f{f}g\u{200b} ({id}) has made no progress for 10 min (no output, no CPU) on w{f}"
            )]
        );
    }

    #[test]
    fn a_stall_seen_late_is_said_once_with_its_length() {
        let id = TaskId::generate();
        let mut said = BTreeMap::new();
        let lines = stall_notices("belt wait", &mut said, &[t(&id, Some(0), false)], 45 * MIN);
        assert_eq!(
            lines,
            vec![format!(
                "belt wait: ci::test ({id}) has made no progress for 45 min (no output, no CPU) on mini"
            )]
        );
        assert!(
            stall_notices("belt wait", &mut said, &[t(&id, Some(0), false)], 49 * MIN).is_empty()
        );
        assert_eq!(
            stall_notices("belt wait", &mut said, &[t(&id, Some(0), false)], 50 * MIN).len(),
            1
        );
    }

    #[test]
    fn a_new_stall_after_a_missed_resume_is_said_as_new() {
        let id = TaskId::generate();
        let mut said = BTreeMap::new();
        stall_notices("belt ci", &mut said, &[t(&id, Some(0), false)], 10 * MIN);
        let lines = stall_notices(
            "belt ci",
            &mut said,
            &[t(&id, Some(15 * MIN), false)],
            25 * MIN,
        );
        assert_eq!(
            lines,
            vec![format!(
                "belt ci: ci::test ({id}) has made no progress for 10 min (no output, no CPU) on mini"
            )]
        );
        // A new stall placed a little late on this clock: its first notice
        // also counts as a whole period said.
        let late = 40 * MIN;
        assert_eq!(
            stall_notices(
                "belt ci",
                &mut said,
                &[t(&id, Some(late), false)],
                late + 10 * MIN - 500
            )
            .len(),
            1
        );
        assert!(stall_notices(
            "belt ci",
            &mut said,
            &[t(&id, Some(late), false)],
            late + 10 * MIN
        )
        .is_empty());
    }

    #[test]
    fn a_task_that_ended_is_forgotten_silently_and_one_never_stalled_says_nothing() {
        let (a, b) = (TaskId::generate(), TaskId::generate());
        let mut said = BTreeMap::new();
        stall_notices("belt ci", &mut said, &[t(&a, Some(0), false)], 10 * MIN);
        // An ended task is not said stalled, even with a stale record.
        let lines = stall_notices(
            "belt ci",
            &mut said,
            &[
                t(&a, Some(0), true),
                t(&b, Some(0), true),
                t(&b, None, false),
            ],
            11 * MIN,
        );
        assert!(lines.is_empty());
        assert!(said.is_empty());
    }

    #[test]
    fn a_task_without_a_name_is_named_by_its_id_and_controls_are_not_printed() {
        let id = TaskId::generate();
        let mut said = BTreeMap::new();
        let task = Watched {
            task_id: &id,
            name: None,
            stalled: Some((0, "w\u{1b}[2J")),
            ended: false,
        };
        let lines = stall_notices("belt exec", &mut said, &[task], 10 * MIN);
        assert_eq!(
            lines,
            vec![format!(
                "belt exec: task {id} has made no progress for 10 min (no output, no CPU) on w\u{fffd}[2J"
            )]
        );
        let named = Watched {
            task_id: &id,
            name: Some("a\nb"),
            stalled: None,
            ended: false,
        };
        assert_eq!(
            stall_notices("belt exec", &mut said, &[named], 11 * MIN),
            vec![format!(
                "belt exec: a\u{fffd}b ({id}) is making progress again, after 11 min without"
            )]
        );
    }
}
