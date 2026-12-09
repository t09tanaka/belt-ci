//! Which workers have stopped reporting their capabilities.
//!
//! `inspect` carries `capabilities: None` for three different things: a
//! worker with no capability profile, one that is still measuring its
//! profile after a start, and one that can no longer vouch for its profile
//! (the host changed under it: a tool was upgraded, a path was rewritten).
//! The wire does not say which. What the parent can tell is a worker that
//! *had* a report in this boot and epoch and now has none: that one is
//! unavailable, and every task would be refused there, so no task is placed
//! on it until its `inspect` carries a report again.
//!
//! A worker that never reported in this boot and epoch (still starting, no
//! profile, or the parent attached after the change) keeps being placed on.
//! If it then refuses submits with an environment mismatch while its report
//! is absent, [`ReportLedger::hold`] puts the worker on hold the same way:
//! the refusal is about the worker, not the task, so it holds for every task
//! until a report arrives or the worker starts again.
//!
//! In memory, like the capacity hold: a lost entry only means the next
//! answer of the worker rebuilds it.
use crate::ids::{AgentEpoch, WorkerBootId, WorkerId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// What a placement says of a worker that had a report and has none.
pub const LOST: &str = "worker_capabilities_v1 report unavailable";
/// The most characters of a worker's own reason that are kept.
const REASON_MAX: usize = 400;

#[derive(Clone, PartialEq, Eq)]
struct Last {
    boot: WorkerBootId,
    epoch: AgentEpoch,
    reported: bool,
}

#[derive(Clone)]
struct Held {
    boot: WorkerBootId,
    epoch: AgentEpoch,
    reason: String,
}

#[derive(Default)]
pub(crate) struct ReportLedger {
    /// The latest `inspect` of each worker.
    last: BTreeMap<WorkerId, Last>,
    /// The boot and epoch in which each worker last gave a report.
    seen: BTreeMap<WorkerId, (WorkerBootId, AgentEpoch)>,
    /// Workers that refused a submit for the environment with no report.
    held: BTreeMap<WorkerId, Held>,
}

/// What changed for a worker: the parent writes the record `doctor` reads.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Change {
    None,
    /// The worker is now unavailable (why).
    Unavailable(String),
    /// The worker reports again, or started afresh.
    Available,
}

impl ReportLedger {
    /// An `inspect` answer: whether it carried a report.
    pub(crate) fn observe(
        &mut self,
        worker: &WorkerId,
        boot: &WorkerBootId,
        epoch: AgentEpoch,
        reported: bool,
    ) -> Change {
        let before = self.reason(worker);
        let first_sight = !self.last.contains_key(worker);
        self.last.insert(
            worker.clone(),
            Last {
                boot: boot.clone(),
                epoch,
                reported,
            },
        );
        if reported {
            self.seen.insert(worker.clone(), (boot.clone(), epoch));
            self.held.remove(worker);
        } else if self
            .held
            .get(worker)
            .is_some_and(|h| h.boot != *boot || h.epoch != epoch)
        {
            // Started again: what it refused before says nothing of this boot.
            self.held.remove(worker);
        }
        match (before, self.reason(worker)) {
            (None, Some(why)) => Change::Unavailable(why),
            (Some(_), None) => Change::Available,
            // A parent that has just started clears what an earlier one left.
            (None, None) if first_sight => Change::Available,
            _ => Change::None,
        }
    }

    /// A submit refused for the environment while the worker's latest
    /// `inspect` carried no report: the worker is held, with its reason.
    /// False when it has a report (the refusal is then about the task).
    pub(crate) fn hold(&mut self, worker: &WorkerId, message: &str) -> Option<Change> {
        let last = self.last.get(worker)?;
        if last.reported {
            return None;
        }
        let was = self.reason(worker);
        let reason: String = message.chars().take(REASON_MAX).collect();
        self.held.insert(
            worker.clone(),
            Held {
                boot: last.boot.clone(),
                epoch: last.epoch,
                reason: reason.clone(),
            },
        );
        Some(match was.as_deref() {
            Some(old) if old == reason => Change::None,
            _ => Change::Unavailable(reason),
        })
    }

    /// Why a worker is not a candidate for any task, as of its latest
    /// `inspect`.
    pub(crate) fn reason(&self, worker: &WorkerId) -> Option<String> {
        let last = self.last.get(worker)?;
        self.reason_for(worker, &last.boot, last.epoch, last.reported)
    }

    /// [`Self::reason`] for an answer in hand, without recording it.
    pub(crate) fn reason_for(
        &self,
        worker: &WorkerId,
        boot: &WorkerBootId,
        epoch: AgentEpoch,
        reported: bool,
    ) -> Option<String> {
        if reported {
            return None;
        }
        if let Some(h) = self
            .held
            .get(worker)
            .filter(|h| h.boot == *boot && h.epoch == epoch)
        {
            return Some(h.reason.clone());
        }
        (self.seen.get(worker) == Some(&(boot.clone(), epoch))).then(|| LOST.to_string())
    }
}

/// The record `doctor` reads: why this worker is not offered any task.
#[derive(Serialize, Deserialize)]
struct Record {
    reason: String,
}

fn path(state: &Path, worker: &WorkerId) -> PathBuf {
    state.join(format!(
        "report-unavailable-{}.json",
        crate::ids::Digest::of_bytes(worker.as_str().as_bytes())
    ))
}

/// Write (`Some`) or remove (`None`) the record of `worker`.
pub(crate) fn record(state: &Path, worker: &WorkerId, reason: Option<&str>) -> std::io::Result<()> {
    match reason {
        Some(reason) => crate::worker::rekey::write(
            &path(state, worker),
            &serde_json::to_vec(&Record {
                reason: reason.chars().take(REASON_MAX).collect(),
            })?,
        ),
        None => match std::fs::remove_file(path(state, worker)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        },
    }
}

/// Why `worker` is not offered any task, as the parent last recorded it.
pub(crate) fn observed(state: &Path, worker: &WorkerId) -> std::io::Result<Option<String>> {
    use std::io::Read;
    match crate::service::resident::secure_file(&path(state, worker), false) {
        Ok(f) => Ok(Some(
            serde_json::from_reader::<_, Record>(std::io::BufReader::new(f.take(4096)))?.reason,
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn w() -> WorkerId {
        WorkerId::parse("w-a").unwrap()
    }
    fn boot(n: u32) -> WorkerBootId {
        WorkerBootId::parse(&format!("boot-{n}")).unwrap()
    }

    #[test]
    fn a_worker_that_never_reported_is_not_unavailable() {
        let mut l = ReportLedger::default();
        // First sight: whatever an earlier parent recorded is cleared.
        assert_eq!(
            l.observe(&w(), &boot(1), AgentEpoch(1), false),
            Change::Available
        );
        assert_eq!(
            l.observe(&w(), &boot(1), AgentEpoch(1), false),
            Change::None
        );
        assert_eq!(l.reason(&w()), None);
    }

    #[test]
    fn a_report_that_goes_missing_makes_the_worker_unavailable_until_it_returns() {
        let mut l = ReportLedger::default();
        l.observe(&w(), &boot(1), AgentEpoch(1), true);
        assert_eq!(
            l.observe(&w(), &boot(1), AgentEpoch(1), false),
            Change::Unavailable(LOST.into())
        );
        assert_eq!(l.reason(&w()).as_deref(), Some(LOST));
        assert_eq!(
            l.observe(&w(), &boot(1), AgentEpoch(1), true),
            Change::Available
        );
        assert_eq!(l.reason(&w()), None);
    }

    #[test]
    fn a_new_boot_or_epoch_is_a_worker_that_is_starting() {
        let mut l = ReportLedger::default();
        l.observe(&w(), &boot(1), AgentEpoch(1), true);
        l.observe(&w(), &boot(1), AgentEpoch(1), false);
        assert_eq!(
            l.observe(&w(), &boot(2), AgentEpoch(1), false),
            Change::Available
        );
        assert_eq!(l.reason(&w()), None);
        l.observe(&w(), &boot(2), AgentEpoch(1), true);
        l.observe(&w(), &boot(2), AgentEpoch(1), false);
        assert!(l.reason(&w()).is_some());
        assert_eq!(
            l.observe(&w(), &boot(2), AgentEpoch(2), false),
            Change::Available
        );
    }

    #[test]
    fn a_refusal_holds_only_a_worker_whose_latest_answer_had_no_report() {
        let mut l = ReportLedger::default();
        assert_eq!(l.hold(&w(), "x"), None, "never inspected");
        l.observe(&w(), &boot(1), AgentEpoch(1), true);
        assert_eq!(l.hold(&w(), "x"), None, "it reports: the task is the cause");
        l.observe(&w(), &boot(1), AgentEpoch(1), false);
        // Lost already: the worker's own reason replaces the generic one.
        assert_eq!(l.hold(&w(), "why"), Some(Change::Unavailable("why".into())));
        assert_eq!(l.hold(&w(), "why"), Some(Change::None));
        assert_eq!(l.reason(&w()).as_deref(), Some("why"));
        assert_eq!(
            l.observe(&w(), &boot(1), AgentEpoch(1), true),
            Change::Available
        );
        assert_eq!(l.reason(&w()), None);
    }

    #[test]
    fn a_hold_without_an_earlier_report_ends_with_the_boot() {
        let mut l = ReportLedger::default();
        l.observe(&w(), &boot(1), AgentEpoch(1), false);
        assert_eq!(l.hold(&w(), "why"), Some(Change::Unavailable("why".into())));
        assert_eq!(
            l.observe(&w(), &boot(2), AgentEpoch(1), false),
            Change::Available
        );
        assert_eq!(l.reason(&w()), None);
    }

    #[test]
    fn the_record_round_trips_and_is_removed() {
        let dir = crate::test_tmp::tempdir().unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(observed(dir.path(), &w()).unwrap(), None);
        record(dir.path(), &w(), Some("why")).unwrap();
        assert_eq!(observed(dir.path(), &w()).unwrap().as_deref(), Some("why"));
        record(dir.path(), &w(), None).unwrap();
        assert_eq!(observed(dir.path(), &w()).unwrap(), None);
        record(dir.path(), &w(), None).unwrap();
    }
}
