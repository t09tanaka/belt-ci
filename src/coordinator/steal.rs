//! Work-stealing (spec chapter 9, "受理済みで未開始のattemptの付け替え"):
//! which attempts that wait on a congested worker before their first command
//! are taken off it, so that their tasks go to a worker that has a free
//! active slot, and that the placement after the retire follows that choice
//! ([`follow`]). An attempt that has begun a step of its own without a
//! command (an artifact download) is not waiting: the store leaves it out of
//! the candidates. Pure: the coordinator brings what it read, and takes the
//! attempt off through the retire (the worker confirms it never started).

use crate::ids::{AttemptId, RunId, WorkerId};
use crate::scheduler::decide::{Decision, Exclusion, Why};
use std::collections::BTreeMap;

/// How long an attempt waits on its worker before it may be taken off it.
pub const MIN_WAIT_MS: u64 = 30_000;

/// How long a retire asked for by work-stealing holds the others back while
/// it waits for its worker's confirmation (a worker that is gone, or does not
/// answer, does not stop work-stealing for good).
pub const CONFIRM_WAIT_MS: u64 = 600_000;

/// How many attempts of one task may be taken off their worker: once one
/// was, the task stays where it is placed next (the worker work-stealing
/// chose, see [`follow`]), so it never goes back and forth.
pub const MAX_PER_TASK: u32 = 1;

/// A worker as it answered `inspect` in the tick, before this parent's
/// load there is read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen {
    pub worker_id: WorkerId,
    pub max_active_task: u32,
    /// The attempts of every member there that are not over.
    pub used: Option<u64>,
}

impl Seen {
    /// With this parent's `active` and `held` attempts there.
    pub fn with_load(&self, active: u32, held: u32) -> Worker {
        Worker {
            id: self.worker_id.clone(),
            max_active_task: self.max_active_task,
            active,
            held,
            used: self.used,
        }
    }
}

/// Whether a placement that left a worker out for `why` means the task
/// cannot go there later either: what it reported or answered does not
/// pass with time.
pub fn lasting(why: Exclusion) -> bool {
    matches!(
        why,
        Exclusion::CapabilityMismatch
            | Exclusion::RefusedTask
            | Exclusion::Unreported
            | Exclusion::InputRefused
    )
}

/// A worker, as this parent knows it in the tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Worker {
    pub id: WorkerId,
    pub max_active_task: u32,
    /// This parent's attempts there that started a command.
    pub active: u32,
    /// This parent's attempts there that are not over (started or not).
    pub held: u32,
    /// The attempts of every member there that are not over, as it answered
    /// `inspect`; `None` when it did not say.
    pub used: Option<u64>,
}

impl Worker {
    /// Active slots nobody holds.
    pub fn free(&self) -> u64 {
        let held = u64::from(self.held).max(self.used.unwrap_or(0));
        u64::from(self.max_active_task).saturating_sub(held)
    }

    /// Its active slots are taken, so an attempt that waits there waits for
    /// one: by this parent's own started attempts, or by more attempts of
    /// every member than it has active slots.
    pub fn congested(&self) -> bool {
        self.active >= self.max_active_task
            || self
                .used
                .is_some_and(|used| used > u64::from(self.max_active_task))
    }
}

/// An attempt that has not started a command on its worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub attempt: AttemptId,
    pub worker: WorkerId,
    pub run: RunId,
    /// When it was placed (wall clock, ms).
    pub placed_at_ms: u64,
    /// Its first command is registered with the worker's
    /// task-traffic-controller and waits there to be admitted: the worker's
    /// CPU is taken, whatever its active slots say.
    pub waiting_admission: bool,
}

/// One attempt to take off `from`, for `to`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Steal {
    pub attempt: AttemptId,
    pub from: WorkerId,
    pub to: WorkerId,
}

/// The attempts to take off their workers now. `candidates` come oldest
/// first; an attempt is taken when it has waited `min_wait_ms` (in use,
/// [`MIN_WAIT_MS`]), its worker is among `victims` and either
/// [`Worker::congested`] or keeping it in admission
/// ([`Candidate::waiting_admission`]), and another of `thieves`
/// has a free active slot and `can_take` its task. Each free slot is given
/// once.
pub fn choose(
    candidates: &[Candidate],
    victims: &[Worker],
    thieves: &[Worker],
    can_take: impl Fn(&WorkerId, &Candidate) -> bool,
    min_wait_ms: u64,
    now_ms: u64,
) -> Vec<Steal> {
    let mut free: BTreeMap<&WorkerId, u64> = thieves.iter().map(|w| (&w.id, w.free())).collect();
    let mut out = Vec::new();
    for c in candidates {
        let waited = now_ms.saturating_sub(c.placed_at_ms) >= min_wait_ms;
        let congested = victims
            .iter()
            .any(|w| w.id == c.worker && (c.waiting_admission || w.congested()));
        if !waited || !congested {
            continue;
        }
        let thief = free
            .iter_mut()
            .find(|(id, n)| **n > 0 && **id != &c.worker && can_take(id, c));
        if let Some((id, n)) = thief {
            *n -= 1;
            out.push(Steal {
                attempt: c.attempt.clone(),
                from: c.worker.clone(),
                to: (*id).clone(),
            });
        }
    }
    out
}

/// The placement of a task whose last attempt work-stealing took off its
/// worker for `to`: `to` wins when it was compared with a usable forecast,
/// whatever the others predict (the steal already found it has a free slot
/// and can take the task). Otherwise, `to` gone, full or silent, the
/// decision stands as it was made. Returns whether `to` won.
pub fn follow(mut decision: Decision, to: Option<&WorkerId>) -> (Decision, bool) {
    let Some(at) = to.and_then(|to| {
        decision
            .compared
            .iter()
            .position(|c| &c.worker_id == to && c.outlook.unusable.is_none())
    }) else {
        return (decision, false);
    };
    if at > 0 {
        let chosen = decision.compared.remove(at);
        decision.winner = Some(chosen.worker_id.clone());
        decision.compared.insert(0, chosen);
        decision.why = Why::Stolen;
    }
    (decision, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::decide::{self, Costs, Outlook, Rules, Unusable};

    fn allow(_: &WorkerId, _: &Candidate) -> bool {
        true
    }

    fn worker(id: &str, max_active_task: u32, active: u32, held: u32, used: Option<u64>) -> Worker {
        Worker {
            id: WorkerId::parse(id).unwrap(),
            max_active_task,
            active,
            held,
            used,
        }
    }

    fn candidate(worker: &str, placed_at_ms: u64) -> Candidate {
        Candidate {
            attempt: AttemptId::generate(),
            worker: WorkerId::parse(worker).unwrap(),
            run: RunId::generate(),
            placed_at_ms,
            waiting_admission: false,
        }
    }

    #[test]
    fn a_seen_worker_takes_the_load_of_this_parent() {
        let seen = Seen {
            worker_id: WorkerId::parse("a").unwrap(),
            max_active_task: 3,
            used: Some(4),
        };
        assert_eq!(seen.with_load(1, 2), worker("a", 3, 1, 2, Some(4)));
    }

    #[test]
    fn only_what_the_worker_reported_or_answered_bars_it_for_good() {
        for why in [
            Exclusion::CapabilityMismatch,
            Exclusion::RefusedTask,
            Exclusion::Unreported,
            Exclusion::InputRefused,
        ] {
            assert!(lasting(why));
        }
        for why in [
            Exclusion::MatrixSpread,
            Exclusion::Unreached,
            Exclusion::SourcePending,
            Exclusion::Draining,
            Exclusion::Full,
            Exclusion::NoForecast,
            Exclusion::NotTaking,
            Exclusion::Capacity,
        ] {
            assert!(!lasting(why));
        }
    }

    #[test]
    fn free_slots_count_the_most_of_what_this_parent_and_every_member_hold() {
        assert_eq!(worker("b", 4, 0, 0, None).free(), 4);
        assert_eq!(worker("b", 4, 1, 3, None).free(), 1);
        assert_eq!(worker("b", 4, 0, 1, Some(3)).free(), 1);
        assert_eq!(worker("b", 4, 0, 3, Some(1)).free(), 1);
        assert_eq!(worker("b", 4, 4, 5, Some(6)).free(), 0);
    }

    #[test]
    fn a_worker_is_congested_when_its_active_slots_are_taken() {
        assert!(!worker("a", 2, 1, 2, None).congested());
        assert!(worker("a", 2, 2, 3, None).congested());
        assert!(worker("a", 2, 3, 3, None).congested());
        // other members' attempts take the slots
        assert!(!worker("a", 2, 0, 1, Some(2)).congested());
        assert!(worker("a", 2, 0, 1, Some(3)).congested());
    }

    #[test]
    fn an_attempt_that_waited_on_a_congested_worker_goes_to_one_with_a_free_slot() {
        let busy = worker("a", 1, 1, 2, None);
        let idle = worker("b", 2, 0, 0, Some(0));
        let now = 100_000;
        let late = candidate("a", now - MIN_WAIT_MS);
        let fresh = candidate("a", now - MIN_WAIT_MS + 1);
        let chosen = choose(
            &[late.clone(), fresh],
            std::slice::from_ref(&busy),
            &[busy.clone(), idle.clone()],
            allow,
            MIN_WAIT_MS,
            now,
        );
        assert_eq!(
            chosen,
            [Steal {
                attempt: late.attempt.clone(),
                from: busy.id.clone(),
                to: idle.id.clone(),
            }]
        );
        // a clock behind the placement waits
        assert!(choose(
            std::slice::from_ref(&late),
            std::slice::from_ref(&busy),
            std::slice::from_ref(&idle),
            allow,
            MIN_WAIT_MS,
            0
        )
        .is_empty());
    }

    #[test]
    fn nothing_is_taken_off_a_worker_that_is_not_congested_or_not_known() {
        let idle = worker("b", 2, 0, 0, None);
        let c = candidate("a", 0);
        let room = worker("a", 2, 1, 2, None);
        assert!(choose(
            std::slice::from_ref(&c),
            &[room],
            std::slice::from_ref(&idle),
            allow,
            MIN_WAIT_MS,
            MIN_WAIT_MS
        )
        .is_empty());
        assert!(choose(&[c], &[], &[idle], allow, MIN_WAIT_MS, MIN_WAIT_MS).is_empty());
    }

    #[test]
    fn an_attempt_waiting_in_admission_is_taken_off_a_worker_with_free_slots() {
        let room = worker("a", 4, 1, 2, Some(2));
        assert!(!room.congested());
        let idle = worker("b", 2, 0, 0, None);
        let mut c = candidate("a", 0);
        let take = |c: &Candidate| {
            choose(
                std::slice::from_ref(c),
                std::slice::from_ref(&room),
                std::slice::from_ref(&idle),
                allow,
                MIN_WAIT_MS,
                MIN_WAIT_MS,
            )
        };
        assert!(take(&c).is_empty());
        c.waiting_admission = true;
        assert_eq!(take(&c).len(), 1);
        // still only off a worker it is known on
        let elsewhere = Candidate {
            worker: WorkerId::parse("z").unwrap(),
            ..c.clone()
        };
        assert!(take(&elsewhere).is_empty());
    }

    #[test]
    fn each_free_slot_is_given_once_and_never_to_the_same_worker_or_one_that_cannot_take_it() {
        let busy = worker("a", 1, 1, 4, None);
        let one = worker("b", 2, 0, 1, None);
        let other = worker("c", 1, 0, 0, None);
        let cs: Vec<Candidate> = (0..4).map(|_| candidate("a", 0)).collect();
        let now = MIN_WAIT_MS;
        // `b` has one free slot, `a` none; `c` cannot take the first one
        let chosen = choose(
            &cs,
            std::slice::from_ref(&busy),
            &[busy.clone(), one.clone(), other.clone()],
            |w, c| !(w == &other.id && c.attempt == cs[0].attempt),
            MIN_WAIT_MS,
            now,
        );
        let to: Vec<(&AttemptId, &WorkerId)> = chosen.iter().map(|s| (&s.attempt, &s.to)).collect();
        assert_eq!(to, [(&cs[0].attempt, &one.id), (&cs[1].attempt, &other.id)]);
        // a worker never takes its own attempt
        let lone = worker("a", 3, 1, 1, Some(0));
        assert_eq!(lone.free(), 2);
        assert!(choose(&cs[..1], &[busy], &[lone], allow, MIN_WAIT_MS, now).is_empty());
    }

    fn decided(outlooks: &[(&str, Outlook)]) -> Decision {
        let candidates = outlooks
            .iter()
            .map(|(name, outlook)| decide::Candidate {
                worker_id: WorkerId::parse(name).unwrap(),
                priority: 0,
                load: 0,
                slots: 0,
                cores: None,
                traffic: None,
                costs: Costs::default(),
                outlook: *outlook,
            })
            .collect();
        let rules = Rules {
            priority_step_ms: 60_000,
            tie_window_ms: 1_000,
            forecast_ttl_ms: 2_000,
        };
        decide::decide(candidates, vec![], rules)
    }

    fn finishing(ms: u64) -> Outlook {
        Outlook {
            finish_ms: Some(ms),
            unusable: None,
            ..Outlook::unusable(Unusable::Refused)
        }
    }

    fn order(d: &Decision) -> Vec<&str> {
        d.compared.iter().map(|c| c.worker_id.as_str()).collect()
    }

    #[test]
    fn the_placement_after_a_steal_goes_to_the_worker_it_chose() {
        let d = decided(&[("a", finishing(10_000)), ("b", finishing(60_000))]);
        assert_eq!(
            (d.winner.as_ref().unwrap().as_str(), d.why),
            ("a", Why::Earliest)
        );
        let to = WorkerId::parse("b").unwrap();
        let (followed, won) = follow(d, Some(&to));
        assert!(won);
        assert_eq!(followed.winner, Some(to));
        assert_eq!(followed.why, Why::Stolen);
        assert_eq!(order(&followed), ["b", "a"], "the winner first");
        assert!(followed.summary().starts_with("b: work-stealing took"));
    }

    #[test]
    fn a_steal_target_that_already_won_keeps_its_reason() {
        let d = decided(&[("a", finishing(60_000)), ("b", finishing(10_000))]);
        let to = WorkerId::parse("b").unwrap();
        let (followed, won) = follow(d.clone(), Some(&to));
        assert!(won);
        assert_eq!(followed, d);
    }

    #[test]
    fn without_a_usable_steal_target_the_decision_stands() {
        let d = decided(&[
            ("a", finishing(10_000)),
            ("b", Outlook::unusable(Unusable::Refused)),
        ]);
        // No steal, a target that was not compared, one that refused.
        for to in [None, Some("z"), Some("b")] {
            let to = to.map(|t| WorkerId::parse(t).unwrap());
            let (followed, won) = follow(d.clone(), to.as_ref());
            assert!(!won, "{to:?}");
            assert_eq!(followed, d, "{to:?}");
        }
    }
}
