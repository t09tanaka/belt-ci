//! The audited journal events with the facts of their rows, for the audit
//! log (`crate::audit`). Reads only columns every coordinator database has
//! had since its first version, so a read-only handle on an older file
//! answers the same. Of a run's `spec_json` only `origin.project` and
//! `origin.branch` are read, and only when they are text.

use super::*;
use crate::audit::mapping::{Facts, KINDS};

impl CoordinatorStore {
    /// The highest event sequence number, 0 for an empty journal.
    pub fn audit_max_seq(&self) -> Result<u64> {
        self.db.call(|c| {
            let max: Option<i64> = c.query_row("SELECT max(seq) FROM event", [], |r| r.get(0))?;
            to_u64(max.unwrap_or(0))
        })
    }

    /// The audited events with `after < seq <= upto`, oldest first, at most
    /// `limit`, each with the facts of its rows (missing rows leave them
    /// empty).
    pub fn audit_events(&self, after: u64, upto: u64, limit: u32) -> Result<Vec<(Event, Facts)>> {
        self.db.call(move |c| {
            let kinds = KINDS.map(|k| format!("'{k}'")).join(",");
            let text = |path: &str| {
                format!("CASE WHEN json_type(r.spec_json,'{path}')='text' THEN json_extract(r.spec_json,'{path}') END")
            };
            let sql = format!(
                "SELECT e.seq, e.run_id, e.attempt_id, e.attempt_seq, e.kind, e.payload_json, e.at_ms,
                        a.task_id, a.worker_id, a.created_at_ms, {project}, {branch}, rt.reason
                 FROM event e
                 LEFT JOIN attempt a ON a.attempt_id = e.attempt_id
                 LEFT JOIN task t ON t.task_id = a.task_id
                 LEFT JOIN run r ON r.run_id = coalesce(e.run_id, t.run_id)
                 LEFT JOIN retire_tombstone rt ON rt.attempt_id = e.attempt_id
                 WHERE e.seq > ?1 AND e.seq <= ?2 AND e.kind IN ({kinds})
                 ORDER BY e.seq LIMIT ?3",
                project = text("$.origin.project"),
                branch = text("$.origin.branch"),
            );
            let mut s = c.prepare(&sql)?;
            let rows = s.query_map(params![to_i64(after)?, to_i64(upto)?, limit], |r| {
                Ok((
                    (
                        r.get::<_, i64>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, Option<i64>>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, i64>(6)?,
                    ),
                    (
                        r.get::<_, Option<String>>(7)?,
                        r.get::<_, Option<String>>(8)?,
                        r.get::<_, Option<i64>>(9)?,
                        r.get::<_, Option<String>>(10)?,
                        r.get::<_, Option<String>>(11)?,
                        r.get::<_, Option<String>>(12)?,
                    ),
                ))
            })?;
            let mut out = Vec::new();
            for row in rows {
                let ((seq, run, attempt, attempt_seq, kind, payload, at), facts) = row?;
                let (task_id, worker_id, created, repo, branch, retire_reason) = facts;
                out.push((
                    Event {
                        seq: to_u64(seq)?,
                        run_id: run,
                        attempt_id: attempt,
                        attempt_seq: attempt_seq.map(to_u64).transpose()?,
                        kind,
                        payload: serde_json::from_str(&payload).unwrap_or(Value::Null),
                        at_ms: to_u64(at)?,
                    },
                    Facts {
                        task_id,
                        worker_id,
                        repo,
                        branch,
                        attempt_created_ms: created.map(to_u64).transpose()?,
                        retire_reason,
                        ..Facts::default()
                    },
                ));
            }
            Ok(out)
        })
    }
}
