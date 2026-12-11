//! Which coordinator journal events and which commands are audited, and the
//! record each becomes. Pure: the rows around an event come in as [`Facts`].

use super::record::Record;
use crate::cli::{Command, GroupSub, WorkersArgs, WorkersSub};
use crate::storage::Event;
use serde_json::Value;

/// The journal kinds [`record_of`] maps; the store reads only these.
pub const KINDS: [&str; 6] = [
    "run_created",
    "run_closed",
    "run_cancel_requested",
    "attempt_state",
    "attempt_terminal",
    "retire_requested",
];

/// The retire reason of work-stealing ([`crate::scheduler::REASON_STEAL`]).
const STEAL: &str = crate::scheduler::REASON_STEAL;

/// Who wrote the record: the same for every record of one process.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Origin {
    pub os_user: Option<String>,
    pub host: Option<String>,
    pub cluster_id: Option<String>,
}

/// What the rows of the event's run, task and attempt say, as far as they
/// are still there. Allowlisted values only.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Facts {
    pub task_id: Option<String>,
    pub worker_id: Option<String>,
    pub repo: Option<String>,
    pub branch: Option<String>,
    pub commit: Option<String>,
    /// When the attempt was created (for `duration_ms`).
    pub attempt_created_ms: Option<u64>,
    /// The reason of the attempt's retire tombstone.
    pub retire_reason: Option<String>,
    /// The run's secret files by name (only `run.created` carries them).
    pub secret_names: Vec<String>,
}

/// A record of `event` with the writer's identity.
pub fn base(event: &str, at_ms: u64, origin: &Origin) -> Record {
    Record {
        os_user: origin.os_user.clone(),
        host: origin.host.clone(),
        cluster_id: origin.cluster_id.clone(),
        ..Record::new(event, at_ms)
    }
}

fn text(value: &Value, key: &str) -> Option<String> {
    value.get(key)?.as_str().map(str::to_string)
}

/// The audit event of a journal event, or `None` for one that is not
/// audited.
pub fn event_name(event: &Event, facts: &Facts) -> Option<&'static str> {
    Some(match event.kind.as_str() {
        "run_created" => "run.created",
        // Appended only when every task of the run succeeded.
        "run_closed" => "run.completed",
        "run_cancel_requested" => "run.cancelled",
        "attempt_state" if event.payload.get("to")? == "active" => "attempt.started",
        "attempt_terminal" => "attempt.finished",
        "retire_requested" if facts.retire_reason.as_deref() == Some(STEAL) => "attempt.stolen",
        "retire_requested" => "attempt.retired",
        _ => return None,
    })
}

/// The record of a journal event, or `None` for one that is not audited.
pub fn record_of(event: &Event, facts: &Facts, origin: &Origin) -> Option<Record> {
    let name = event_name(event, facts)?;
    let mut record = base(name, event.at_ms, origin);
    record.run_id = event.run_id.clone();
    record.attempt_id = event.attempt_id.clone();
    record.task_id = facts.task_id.clone();
    record.worker_id = facts.worker_id.clone();
    record.repo = facts.repo.clone();
    record.branch = facts.branch.clone();
    record.commit = facts.commit.clone();
    match name {
        "run.created" => record.secret_names = facts.secret_names.clone(),
        "run.completed" => record.outcome = Some("succeeded".into()),
        "run.cancelled" => record.outcome = Some("cancelled".into()),
        "attempt.finished" => {
            record.outcome = text(&event.payload, "outcome");
            let exit = event.payload.get("exit");
            record.exit_code = exit.and_then(|e| e.get("code")?.as_i64());
            record.signal = exit.and_then(|e| e.get("signal")?.as_i64());
            record.duration_ms = facts
                .attempt_created_ms
                .map(|created| event.at_ms.saturating_sub(created));
        }
        "attempt.retired" | "attempt.stolen" => record.reason = facts.retire_reason.clone(),
        _ => {}
    }
    Some(record)
}

/// The audit event of an administrative command, or `None` for any other.
pub fn admin_event(command: &Command) -> Option<&'static str> {
    Some(match command {
        Command::Init { .. } => "admin.init",
        Command::Upgrade { .. } => "admin.upgrade",
        Command::Workers(WorkersArgs { sub: Some(sub) }) => match sub {
            WorkersSub::Add { .. } => "admin.workers.add",
            WorkersSub::Forget { .. } => "admin.workers.remove",
            WorkersSub::Upgrade { .. } => "admin.workers.upgrade",
            WorkersSub::Rename { .. } => "admin.workers.rename",
            _ => return None,
        },
        Command::Group {
            command: Some(GroupSub::RotateKey { .. }),
        } => "admin.group.rotate_key",
        _ => return None,
    })
}

/// The record of an administrative command that ended with `exit_code`.
pub fn admin_record(event: &str, exit_code: i32, at_ms: u64, origin: &Origin) -> Record {
    let mut record = base(event, at_ms, origin);
    record.outcome = Some(if exit_code == 0 { "ok" } else { "error" }.into());
    record.exit_code = Some(i64::from(exit_code));
    record
}

/// The record of `belt ci` reporting earlier runs instead of running:
/// `reused_from` are the runs it reported (each once, in order).
pub fn reuse_record(reused_from: &[String], at_ms: u64, origin: &Origin) -> Record {
    let mut record = base("run.reused", at_ms, origin);
    for run in reused_from {
        if !record.reused_from.contains(run) {
            record.reused_from.push(run.clone());
        }
    }
    record
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use serde_json::json;

    fn event(kind: &str, payload: Value) -> Event {
        Event {
            seq: 7,
            run_id: Some("run_1".into()),
            attempt_id: Some("att_1".into()),
            attempt_seq: Some(1),
            kind: kind.into(),
            payload,
            at_ms: 5_000,
        }
    }

    fn origin() -> Origin {
        Origin {
            os_user: Some("u".into()),
            host: Some("h".into()),
            cluster_id: Some("c".into()),
        }
    }

    fn facts() -> Facts {
        Facts {
            task_id: Some("task_1".into()),
            worker_id: Some("w".into()),
            repo: Some("acme/app".into()),
            branch: Some("main".into()),
            commit: Some("abc".into()),
            attempt_created_ms: Some(1_000),
            retire_reason: None,
            secret_names: vec![".env".into()],
        }
    }

    fn name(kind: &str, payload: Value, reason: Option<&str>) -> Option<String> {
        let mut f = facts();
        f.retire_reason = reason.map(str::to_string);
        record_of(&event(kind, payload), &f, &origin()).map(|r| r.event)
    }

    #[test]
    fn maps_the_audited_kinds_only() {
        assert_eq!(
            name("run_created", Value::Null, None).unwrap(),
            "run.created"
        );
        assert_eq!(
            name("run_closed", json!({}), None).unwrap(),
            "run.completed"
        );
        assert_eq!(
            name("run_cancel_requested", Value::Null, None).unwrap(),
            "run.cancelled"
        );
        assert_eq!(
            name(
                "attempt_state",
                json!({"from":"starting","to":"active"}),
                None
            )
            .unwrap(),
            "attempt.started"
        );
        assert_eq!(name("attempt_state", json!({"to":"ready"}), None), None);
        assert_eq!(name("attempt_state", Value::Null, None), None);
        assert_eq!(
            name("attempt_terminal", json!({"outcome":"failed"}), None).unwrap(),
            "attempt.finished"
        );
        assert_eq!(
            name("retire_requested", Value::Null, Some("steal")).unwrap(),
            "attempt.stolen"
        );
        assert_eq!(
            name("retire_requested", Value::Null, Some("worker_drifted")).unwrap(),
            "attempt.retired"
        );
        assert_eq!(
            name("retire_requested", Value::Null, None).unwrap(),
            "attempt.retired"
        );
        assert_eq!(name("retire_confirmed", Value::Null, None), None);
        assert_eq!(name("collected", Value::Null, None), None);
        for kind in KINDS {
            assert!(name(kind, json!({"to":"active"}), None).is_some(), "{kind}");
        }
    }

    #[test]
    fn a_finished_attempt_carries_outcome_exit_and_duration() {
        let payload = json!({"outcome":"failed","exit":{"code":2},"timeout":null});
        let r = record_of(&event("attempt_terminal", payload), &facts(), &origin()).unwrap();
        assert_eq!(r.outcome.as_deref(), Some("failed"));
        assert_eq!((r.exit_code, r.signal), (Some(2), None));
        assert_eq!(r.duration_ms, Some(4_000));
        assert_eq!(r.ts, "1970-01-01T00:00:05.000Z");
        assert_eq!(
            (
                r.os_user.as_deref(),
                r.host.as_deref(),
                r.cluster_id.as_deref()
            ),
            (Some("u"), Some("h"), Some("c"))
        );
        assert_eq!(
            (
                r.run_id.as_deref(),
                r.task_id.as_deref(),
                r.attempt_id.as_deref(),
                r.worker_id.as_deref()
            ),
            (Some("run_1"), Some("task_1"), Some("att_1"), Some("w"))
        );
        assert_eq!(
            (r.repo.as_deref(), r.branch.as_deref(), r.commit.as_deref()),
            (Some("acme/app"), Some("main"), Some("abc"))
        );
        assert!(r.secret_names.is_empty());

        let signalled = json!({"outcome":"interrupted","exit":{"signal":9}});
        let mut f = facts();
        f.attempt_created_ms = Some(9_000);
        let r = record_of(&event("attempt_terminal", signalled), &f, &origin()).unwrap();
        assert_eq!((r.exit_code, r.signal), (None, Some(9)));
        assert_eq!(r.duration_ms, Some(0));
        f.attempt_created_ms = None;
        let r = record_of(&event("attempt_terminal", json!({})), &f, &origin()).unwrap();
        assert_eq!((r.outcome, r.exit_code, r.duration_ms), (None, None, None));
    }

    #[test]
    fn run_and_retire_records_carry_their_own_fields() {
        let created = record_of(&event("run_created", Value::Null), &facts(), &origin()).unwrap();
        assert_eq!(created.secret_names, vec![".env".to_string()]);
        assert_eq!(created.outcome, None);
        let closed = record_of(&event("run_closed", json!({})), &facts(), &origin()).unwrap();
        assert_eq!(closed.outcome.as_deref(), Some("succeeded"));
        assert!(closed.secret_names.is_empty());
        let cancelled = record_of(
            &event("run_cancel_requested", Value::Null),
            &facts(),
            &origin(),
        )
        .unwrap();
        assert_eq!(cancelled.outcome.as_deref(), Some("cancelled"));
        let mut f = facts();
        f.retire_reason = Some("steal".into());
        let stolen = record_of(&event("retire_requested", Value::Null), &f, &origin()).unwrap();
        assert_eq!(stolen.reason.as_deref(), Some("steal"));
        assert_eq!(stolen.duration_ms, None);
        let started = record_of(
            &event("attempt_state", json!({"to":"active"})),
            &facts(),
            &origin(),
        )
        .unwrap();
        assert_eq!((started.reason, started.outcome), (None, None));
    }

    fn admin(args: &[&str]) -> Option<&'static str> {
        let cli = crate::cli::Cli::try_parse_from(args).unwrap();
        admin_event(&cli.command)
    }

    #[test]
    fn names_the_administrative_commands() {
        assert_eq!(admin(&["belt", "init"]), Some("admin.init"));
        assert_eq!(admin(&["belt", "upgrade"]), Some("admin.upgrade"));
        assert_eq!(
            admin(&["belt", "workers", "add", "w1", "--ssh", "u@h"]),
            Some("admin.workers.add")
        );
        assert_eq!(
            admin(&["belt", "workers", "forget", "w1"]),
            Some("admin.workers.remove")
        );
        assert_eq!(
            admin(&["belt", "workers", "upgrade", "w1"]),
            Some("admin.workers.upgrade")
        );
        assert_eq!(
            admin(&["belt", "workers", "rename", "w1", "mini-1"]),
            Some("admin.workers.rename")
        );
        assert_eq!(admin(&["belt", "workers", "start", "w1"]), None);
        assert_eq!(admin(&["belt", "workers"]), None);
        assert_eq!(
            admin(&["belt", "group", "rotate-key"]),
            Some("admin.group.rotate_key")
        );
        assert_eq!(admin(&["belt", "group"]), None);
        assert_eq!(admin(&["belt", "doctor"]), None);
    }

    #[test]
    fn admin_and_reuse_records() {
        let ok = admin_record("admin.init", 0, 0, &origin());
        assert_eq!(
            (ok.outcome.as_deref(), ok.exit_code, ok.host.as_deref()),
            (Some("ok"), Some(0), Some("h"))
        );
        let bad = admin_record("admin.init", 3, 0, &origin());
        assert_eq!(
            (bad.outcome.as_deref(), bad.exit_code),
            (Some("error"), Some(3))
        );
        let reused = reuse_record(
            &["run_a".into(), "run_b".into(), "run_a".into()],
            0,
            &origin(),
        );
        assert_eq!(reused.event, "run.reused");
        assert_eq!(reused.reused_from, vec!["run_a", "run_b"]);
    }
}
