//! Sampling a running command for [`super::stall`]: its output bytes and
//! the CPU time of its process tree, now and then, and the record of each
//! change in the worker's event journal ([`STALL_EVENT`]), which the agent
//! reports to the coordinator with the attempt's status.
//!
//! The tree is the command, what is below it in the process table, and the
//! descendants task-traffic-controller recorded while it ran (so a process
//! that lost its parent is still counted).

use super::stall::{
    merge_pending, sample_every_ms, Change, ProcessKey, Progress, Sample, STALL_EVENT,
};
use crate::ids::AttemptId;
use crate::platform;
use crate::storage::WorkerStore;
use serde_json::json;
use std::collections::BTreeMap;
use task_traffic_controller::lineage::{descendants_of, Tracked};
use task_traffic_controller::managed::{self, Loaded};
use task_traffic_controller::process::TableReader;
use task_traffic_controller::Context;

/// The progress of the command of one node while it runs.
pub(crate) struct ProgressWatch {
    window_ms: u64,
    every_ms: u64,
    next_ms: Option<u64>,
    progress: Option<Progress>,
    table: TableReader,
    /// A change not written to the journal yet: tried again at each look.
    pending: Option<Change>,
}

impl ProgressWatch {
    /// Watch a node of `attempt`. A stall the journal still records (an
    /// earlier node whose end could not be written) is ended first: this
    /// node has not stalled yet.
    pub(crate) fn new(window_ms: u64, store: &WorkerStore, attempt: &AttemptId) -> Self {
        let left = recorded_since(store, attempt).ok().flatten().is_some();
        ProgressWatch {
            window_ms,
            every_ms: sample_every_ms(window_ms),
            next_ms: None,
            progress: None,
            table: TableReader::new(),
            pending: left.then_some(Change::Resumed),
        }
    }

    /// One look of the supervisor: a sample when one is due and the
    /// command's PID is known (`output_bytes` is what its spool took so
    /// far), then the journal is told of what changed. A write that fails
    /// is tried again at the next look; it never stops the command.
    pub(crate) fn look(
        &mut self,
        ctx: &Context,
        id: &str,
        pid: Option<u32>,
        output_bytes: u64,
        store: &WorkerStore,
        attempt: &AttemptId,
    ) {
        if let Some(change) = self.sample(ctx, id, pid, output_bytes) {
            self.pending = merge_pending(self.pending, change);
        }
        self.flush(store, attempt);
    }

    /// The node is over, and so is a stall it was in: said in the journal,
    /// best effort (the next node, or the end of the attempt, covers a
    /// write that fails).
    pub(crate) fn end(mut self, store: &WorkerStore, attempt: &AttemptId) {
        if self.stalled() {
            self.pending = merge_pending(self.pending, Change::Resumed);
        }
        self.flush(store, attempt);
    }

    fn flush(&mut self, store: &WorkerStore, attempt: &AttemptId) {
        if let Some(change) = self.pending {
            if record(store, attempt, change).is_ok() {
                self.pending = None;
            }
        }
    }

    fn sample(
        &mut self,
        ctx: &Context,
        id: &str,
        pid: Option<u32>,
        output_bytes: u64,
    ) -> Option<Change> {
        let now = platform::monotonic_ms();
        let pid = pid?;
        if self.next_ms.is_some_and(|next| now < next) {
            return None;
        }
        self.next_ms = Some(now.saturating_add(self.every_ms));
        let sample = Sample {
            at_ms: now,
            output_bytes,
            cpu: self.tree_cpu(ctx, id, pid),
        };
        match &mut self.progress {
            Some(progress) => progress.observe(&sample),
            None => {
                self.progress = Some(Progress::new(self.window_ms, &sample));
                None
            }
        }
    }

    /// Whether the command is stalled now.
    pub(crate) fn stalled(&self) -> bool {
        self.progress.as_ref().is_some_and(Progress::stalled)
    }

    /// The CPU time of each process of the tree of `pid`; `None` when none
    /// of it could be read.
    fn tree_cpu(&mut self, ctx: &Context, id: &str, pid: u32) -> Option<BTreeMap<ProcessKey, u64>> {
        let table = self.table.read();
        let root = table.iter().find(|r| r.proc.pid == pid)?.proc;
        let tracked = match managed::load_sidecar(ctx, id) {
            Loaded::Ok(sidecar) => sidecar.tracked(),
            _ => Tracked::default(),
        };
        let cpu: BTreeMap<ProcessKey, u64> = std::iter::once(root)
            .chain(descendants_of(&table, root, &tracked.descendants))
            .filter_map(|p| {
                let used = platform::process_cpu_ms(p.pid)?;
                Some(((p.pid, p.start_time.unwrap_or(0)), used))
            })
            .collect();
        (!cpu.is_empty()).then_some(cpu)
    }
}

/// Record `change` of the attempt in the worker's event journal, with the
/// start of a stall moved from the monotonic clock it was measured on to
/// the wall clock.
pub(crate) fn record(
    store: &WorkerStore,
    attempt: &AttemptId,
    change: Change,
) -> crate::storage::Result<()> {
    let Some(a) = store.get(attempt)? else {
        return Ok(());
    };
    let since = match change {
        Change::Stalled { since_ms } => {
            let ago = platform::monotonic_ms().saturating_sub(since_ms);
            Some(platform::wall_ms().saturating_sub(ago))
        }
        Change::Resumed => None,
    };
    store.append_event(
        Some(&a.run_id),
        Some(attempt),
        STALL_EVENT,
        &json!({ "stalled_since_ms": since }),
        platform::wall_ms(),
    )?;
    Ok(())
}

/// When the last record of the attempt in the worker's journal says it
/// stalled (the worker's wall clock), if it does.
pub(crate) fn recorded_since(
    store: &WorkerStore,
    attempt: &AttemptId,
) -> crate::storage::Result<Option<u64>> {
    Ok(store
        .events_of(attempt, STALL_EVENT)?
        .last()
        .and_then(|e| e.payload.get("stalled_since_ms"))
        .and_then(serde_json::Value::as_u64))
}
