//! Forecast answers a tick may use again. No clock, no worker, no store:
//! values in, values out.
//!
//! A worker's forecast answers one question: what would this workload take
//! here, beside the work the worker holds and the work the parent has sent it
//! that it has not acknowledged. Two tasks that ask the same question of the
//! same worker (the legs of a matrix, jobs of one shape) get the same answer,
//! so the second need not cross the link for it. The question names the
//! worker's boot and agent, the workload (but not the attempt it is for) and
//! the pending work, so a placement on the worker, which changes the pending
//! work, makes the next question a different one.

use crate::ids::WorkerId;
use std::collections::BTreeMap;

/// How many different questions are kept per worker; the oldest goes first.
pub const KEPT_PER_WORKER: usize = 8;

/// The question a forecast asks, as text: what the worker is asked
/// (`workload`, `pending`, as serialized, the workload still naming its
/// attempt `attempt`) of which worker incarnation (`boot`, `agent_epoch`).
/// The attempt is left out: it only labels the nodes.
pub fn question(
    workload: &str,
    attempt: &str,
    pending: &str,
    boot: &str,
    agent_epoch: u64,
) -> String {
    let label = if attempt.is_empty() {
        workload.to_owned()
    } else {
        workload.replace(attempt, "")
    };
    format!("{boot}/{agent_epoch}/{label}/{pending}")
}

/// An answer is used again while it is young: well inside the life it and the
/// rules give it, so that the decision made with it is the one a fresh answer
/// would have led to (an answer judged expired is not a stand-in for one asked
/// now).
pub fn reusable(age_ms: u64, own_ttl_ms: u64, answer_ttl_ms: u64) -> bool {
    age_ms.saturating_mul(2) < own_ttl_ms.min(answer_ttl_ms)
}

/// The answers of one tick, by worker and question.
#[derive(Debug)]
pub struct ForecastMemo<A> {
    held: BTreeMap<WorkerId, Vec<(String, A)>>,
}

impl<A> Default for ForecastMemo<A> {
    fn default() -> Self {
        ForecastMemo {
            held: BTreeMap::new(),
        }
    }
}

impl<A: Clone> ForecastMemo<A> {
    /// The answer kept for this question of the worker, if `fresh` says it
    /// can still be used.
    pub fn recall(
        &self,
        worker: &WorkerId,
        question: &str,
        fresh: impl Fn(&A) -> bool,
    ) -> Option<A> {
        self.held
            .get(worker)?
            .iter()
            .find(|(asked, answer)| asked == question && fresh(answer))
            .map(|(_, answer)| answer.clone())
    }

    /// Keep the answer to a question (replacing one kept for it before).
    pub fn remember(&mut self, worker: &WorkerId, question: String, answer: A) {
        let kept = self.held.entry(worker.clone()).or_default();
        kept.retain(|(asked, _)| asked != &question);
        kept.push((question, answer));
        if kept.len() > KEPT_PER_WORKER {
            kept.remove(0);
        }
    }

    /// Nothing is kept of the worker: what it holds changed.
    pub fn forget(&mut self, worker: &WorkerId) {
        self.held.remove(worker);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn worker(name: &str) -> WorkerId {
        WorkerId::parse(name).unwrap()
    }

    #[test]
    fn the_attempt_a_workload_is_for_is_not_part_of_the_question() {
        let one = question(r#"{"attempt":"att_1","n":1}"#, "att_1", "[]", "b", 1);
        let other = question(r#"{"attempt":"att_2","n":1}"#, "att_2", "[]", "b", 1);
        assert_eq!(one, other);
        let different = question(r#"{"attempt":"att_2","n":2}"#, "att_2", "[]", "b", 1);
        assert_ne!(one, different);
    }

    #[test]
    fn the_pending_work_and_the_worker_incarnation_are_part_of_the_question() {
        let base = question("w", "a", "[]", "boot", 1);
        assert_ne!(base, question("w", "a", "[1]", "boot", 1));
        assert_ne!(base, question("w", "a", "[]", "other", 1));
        assert_ne!(base, question("w", "a", "[]", "boot", 2));
        // no attempt to leave out
        assert_eq!(question("w", "", "[]", "boot", 1), "boot/1/w/[]");
    }

    #[test]
    fn an_answer_is_used_again_only_in_the_first_half_of_its_life() {
        assert!(reusable(0, 1000, 1000));
        assert!(reusable(499, 1000, 5000));
        assert!(!reusable(500, 1000, 5000));
        assert!(!reusable(400, 5000, 700));
        assert!(!reusable(0, 0, 1000));
        assert!(!reusable(u64::MAX, u64::MAX, u64::MAX));
    }

    #[test]
    fn an_answer_comes_back_for_its_question_of_its_worker_while_it_is_fresh() {
        let mut memo = ForecastMemo::default();
        let (a, b) = (worker("a"), worker("b"));
        memo.remember(&a, "q".into(), 1u32);
        assert_eq!(memo.recall(&a, "q", |_| true), Some(1));
        assert_eq!(memo.recall(&a, "other", |_| true), None);
        assert_eq!(memo.recall(&b, "q", |_| true), None);
        assert_eq!(memo.recall(&a, "q", |_| false), None);
    }

    #[test]
    fn a_new_answer_replaces_the_one_kept_for_the_question() {
        let mut memo = ForecastMemo::default();
        let a = worker("a");
        memo.remember(&a, "q".into(), 1u32);
        memo.remember(&a, "q".into(), 2);
        assert_eq!(memo.recall(&a, "q", |_| true), Some(2));
    }

    #[test]
    fn a_worker_keeps_a_bounded_number_of_questions_and_forgets_them_all_at_once() {
        let mut memo = ForecastMemo::default();
        let a = worker("a");
        let b = worker("b");
        for n in 0..=KEPT_PER_WORKER {
            memo.remember(&a, format!("q{n}"), n);
        }
        memo.remember(&b, "q0".into(), 99);
        assert_eq!(memo.recall(&a, "q0", |_| true), None);
        assert_eq!(memo.recall(&a, "q1", |_| true), Some(1));
        assert_eq!(
            memo.recall(&a, &format!("q{KEPT_PER_WORKER}"), |_| true),
            Some(KEPT_PER_WORKER)
        );
        memo.forget(&a);
        assert_eq!(memo.recall(&a, "q1", |_| true), None);
        assert_eq!(memo.recall(&b, "q0", |_| true), Some(99));
    }
}
