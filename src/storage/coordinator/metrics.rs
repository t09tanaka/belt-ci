//! Counts for `belt metrics`: one grouped read each, never a scan of rows
//! into memory.
use super::*;

/// Runs retained in the database, by what they came to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunCounts {
    /// Closed: every task ended with success and its results were collected.
    pub succeeded: u64,
    /// Not closed, and a task's current attempt ended without success.
    pub failed: u64,
    /// Not closed, no task failed, and a task was cancelled.
    pub cancelled: u64,
    /// Everything else that is not closed.
    pub open: u64,
}

/// Terminal attempts retained in the database.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct AttemptDurations {
    pub count: u64,
    pub seconds: f64,
}

impl CoordinatorStore {
    /// Runs by outcome. A run closes only when it succeeded, so a run that
    /// failed or was cancelled stays open and is told apart by its tasks'
    /// current attempts (the ones `top` reads; tasks that only discover the
    /// plan are left out). A run being pruned is not counted.
    pub fn run_counts(&self) -> Result<RunCounts> {
        let (cancel, pruning, retry) = (self.task_cancel, self.pruning, self.retry_boundaries);
        self.db.call(move |c| {
            let boundary = query::current_boundary(retry);
            let unmarked = unmarked("r", pruning);
            let outcome = "json_extract(a.termination_json,'$.outcome')";
            let stopped = if cancel {
                format!("(a.state='terminal' AND {outcome}='cancelled') OR t.cancel_requested_at_ms IS NOT NULL")
            } else {
                format!("a.state='terminal' AND {outcome}='cancelled'")
            };
            let sql = format!(
                "SELECT CASE WHEN closed THEN 'succeeded' WHEN failed>0 THEN 'failed'
                        WHEN stopped>0 THEN 'cancelled' ELSE 'open' END, count(*)
                 FROM (SELECT r.closed_at_ms IS NOT NULL AS closed,
                        coalesce(sum(a.state='terminal' AND {outcome}<>'succeeded' AND {outcome}<>'cancelled'),0) AS failed,
                        coalesce(sum({stopped}),0) AS stopped
                       FROM run r
                       LEFT JOIN task t ON t.run_id=r.run_id
                            AND coalesce(json_extract(t.spec_json,'$.ci.task.inputs.belt_discovery.applied'),0)=0
                       LEFT JOIN attempt a ON a.attempt_id=(SELECT aa.attempt_id FROM attempt aa
                            WHERE aa.task_id=t.task_id AND aa.retired=0 {boundary} ORDER BY aa.generation DESC LIMIT 1)
                       WHERE {unmarked}
                       GROUP BY r.run_id)
                 GROUP BY 1"
            );
            let mut counts = RunCounts::default();
            let mut q = c.prepare(&sql)?;
            let mut rows = q.query([])?;
            while let Some(row) = rows.next()? {
                let (word, n): (String, i64) = (row.get(0)?, row.get(1)?);
                let n = to_u64(n)?;
                match word.as_str() {
                    "succeeded" => counts.succeeded = n,
                    "failed" => counts.failed = n,
                    "cancelled" => counts.cancelled = n,
                    _ => counts.open = n,
                }
            }
            Ok(counts)
        })
    }

    /// How many attempts ended, and the seconds they took from creation to
    /// the end.
    pub fn attempt_durations(&self) -> Result<AttemptDurations> {
        let pruning = self.pruning;
        self.db.call(move |c| {
            let unmarked = unmarked("r", pruning);
            let sql = format!(
                "SELECT count(*), coalesce(sum(max(a.terminal_at_ms-a.created_at_ms,0)),0)
                 FROM attempt a JOIN task t ON t.task_id=a.task_id JOIN run r ON r.run_id=t.run_id
                 WHERE a.state='terminal' AND {unmarked}"
            );
            let (count, ms): (i64, i64) = c.query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))?;
            Ok(AttemptDurations {
                count: to_u64(count)?,
                seconds: ms as f64 / 1000.0,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{AttemptId, Digest, RunId, TaskId};
    use crate::state::{AttemptState, Outcome, Termination};
    use crate::storage::NewAttempt;
    use serde_json::json;

    /// A run with one task; its attempt is created at `start` and, with an
    /// outcome, ends at `end`.
    fn run_with(
        store: &CoordinatorStore,
        outcome: Option<Option<Outcome>>,
        start: u64,
        end: u64,
    ) -> RunId {
        let run = RunId::generate();
        store
            .create_run(&run, None, None, &json!({}), start)
            .unwrap();
        if let Some(outcome) = outcome {
            let task = TaskId::generate();
            store
                .create_task(&task, &run, &json!({"commands": []}), start)
                .unwrap();
            let aid = AttemptId::generate();
            store
                .create_attempt(
                    NewAttempt {
                        attempt_id: aid.clone(),
                        task_id: task,
                        worker_id: crate::ids::WorkerId::parse("mac").unwrap(),
                        payload_hash: Digest::of_bytes(b"payload"),
                        permit_id: None,
                    },
                    start,
                )
                .unwrap();
            for state in [
                AttemptState::Preparing,
                AttemptState::Ready,
                AttemptState::Starting,
                AttemptState::Active,
            ] {
                store.transition_attempt(&aid, state, start).unwrap();
            }
            if let Some(outcome) = outcome {
                store
                    .transition_attempt(&aid, AttemptState::Finalizing, end)
                    .unwrap();
                store
                    .finalize_attempt(&aid, Termination::new(outcome, None, None).unwrap(), end)
                    .unwrap();
            }
        }
        run
    }

    #[test]
    fn an_empty_database_counts_nothing() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = CoordinatorStore::open(dir.path(), 1).unwrap();
        assert_eq!(store.run_counts().unwrap(), RunCounts::default());
        assert_eq!(
            store.attempt_durations().unwrap(),
            AttemptDurations::default()
        );
    }

    #[test]
    fn runs_are_counted_by_outcome_from_a_read_only_handle() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = CoordinatorStore::open(dir.path(), 1).unwrap();
        let done = run_with(&store, Some(Some(Outcome::Succeeded)), 1_000, 3_500);
        store.close_run(&done, 4_000).unwrap();
        run_with(&store, Some(Some(Outcome::Succeeded)), 1_000, 2_000); // open, all passed so far
        run_with(&store, Some(Some(Outcome::Failed)), 1_000, 2_000);
        run_with(&store, Some(Some(Outcome::Interrupted)), 1_000, 2_000);
        run_with(&store, Some(Some(Outcome::Cancelled)), 1_000, 2_000);
        run_with(&store, Some(None), 1_000, 0); // running
        run_with(&store, None, 1_000, 0); // no task
        let expected = RunCounts {
            succeeded: 1,
            failed: 2,
            cancelled: 1,
            open: 3,
        };
        assert_eq!(store.run_counts().unwrap(), expected);
        drop(store);
        let reader = CoordinatorStore::open_read_only(dir.path()).unwrap();
        assert_eq!(reader.run_counts().unwrap(), expected);
    }

    #[test]
    fn attempt_durations_sum_the_terminal_attempts_only() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = CoordinatorStore::open(dir.path(), 1).unwrap();
        run_with(&store, Some(Some(Outcome::Succeeded)), 1_000, 3_500);
        run_with(&store, Some(Some(Outcome::Failed)), 10_000, 10_500);
        run_with(&store, Some(None), 1_000, 0);
        assert_eq!(
            store.attempt_durations().unwrap(),
            AttemptDurations {
                count: 2,
                seconds: 3.0
            }
        );
    }
}
