//! The indexes of the hot walks: the plans of the SQL the store runs (the
//! same strings, from the functions that build them), the mark of a closed
//! collection that triggers keep on its attempt, and a file of the version
//! before (read as it is, and migrated).

use super::collect::collectable_sql;
use super::live_log::live_log_targets_sql;
use super::*;
use crate::state::{Exit, Outcome};
use crate::storage::schema;
use serde_json::json;

fn plan(c: &Connection, sql: &str) -> Vec<String> {
    let mut s = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let n = s.parameter_count();
    let args: Vec<rusqlite::types::Value> = (0..n).map(|_| rusqlite::types::Value::Null).collect();
    s.query_map(rusqlite::params_from_iter(args), |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap()
}

/// No line of `plan` reads every row of a table (`SCAN <table or alias>`
/// without an index; a scan of a partial index reads only the rows the
/// index holds).
fn no_full_scan(plan: &[String]) {
    for line in plan {
        let full =
            line.starts_with("SCAN ") && !line.contains("USING") && line != "SCAN CONSTANT ROW";
        assert!(!full, "full scan: {plan:?}");
    }
}

struct Fx {
    _dir: tempfile::TempDir,
    store: CoordinatorStore,
    run: RunId,
}

fn fx() -> Fx {
    let dir = crate::test_tmp::tempdir().unwrap();
    let store = CoordinatorStore::open(dir.path(), 1).unwrap();
    let run = RunId::generate();
    store.create_run(&run, None, None, &json!({}), 1).unwrap();
    Fx {
        _dir: dir,
        store,
        run,
    }
}

fn hash() -> PayloadHash {
    PayloadHash::parse(&format!("sha256:{}", "a".repeat(64))).unwrap()
}

impl Fx {
    /// An attempt of a new task on `worker`, accepted, with a placement
    /// that carries a payload; ended when `end`.
    fn attempt(&self, worker: &str, end: bool) -> AttemptId {
        let task = TaskId::generate();
        self.store
            .create_task(&task, &self.run, &json!({}), 1)
            .unwrap();
        let a = self
            .store
            .create_attempt(
                NewAttempt {
                    attempt_id: AttemptId::generate(),
                    task_id: task.clone(),
                    worker_id: WorkerId::parse(worker).unwrap(),
                    payload_hash: hash(),
                    permit_id: None,
                },
                2,
            )
            .unwrap();
        self.store
            .record_placement(
                &task,
                &a.worker_id,
                Some(&a.attempt_id),
                &json!({"payload": {"n": 1}}),
                3,
            )
            .unwrap();
        let id = a.attempt_id.to_string();
        self.store
            .db
            .write(move |tx| {
                tx.execute(
                    "UPDATE attempt SET receipts_json=json_set(receipts_json,'$.worker_accepted_at_ms',4) WHERE attempt_id=?1",
                    [&id],
                )?;
                Ok(())
            })
            .unwrap();
        if end {
            for s in [
                AttemptState::Preparing,
                AttemptState::Ready,
                AttemptState::Starting,
                AttemptState::Active,
                AttemptState::Finalizing,
            ] {
                self.store.transition_attempt(&a.attempt_id, s, 5).unwrap();
            }
            let done = Termination::new(Outcome::Succeeded, Some(Exit::Code(0)), None).unwrap();
            self.store.finalize_attempt(&a.attempt_id, done, 6).unwrap();
        }
        a.attempt_id
    }

    fn sql(&self, sql: &str) {
        let sql = sql.to_string();
        self.store
            .db
            .write(move |tx| Ok(tx.execute_batch(&sql)?))
            .unwrap();
    }

    /// A mix of every case the walks tell apart, on two workers: live and
    /// ended attempts, retired ones, and collections absent, open and
    /// closed. Returns the attempt ids in order of creation.
    fn mix(&self) -> Vec<AttemptId> {
        let mut out = Vec::new();
        for i in 0..24u32 {
            let worker = if i % 2 == 0 { "mini-a" } else { "mini-b" };
            let id = self.attempt(worker, i % 6 != 0);
            let a = id.to_string();
            match i % 4 {
                1 => self.sql(&format!("INSERT INTO collection(attempt_id,updated_at_ms) VALUES('{a}',7)")),
                2 => self.sql(&format!("INSERT INTO collection(attempt_id,verdict,acked_at_ms,closed_at_ms,updated_at_ms) VALUES('{a}','complete',8,8,8)")),
                _ => {}
            }
            if i % 5 == 3 {
                self.sql(&format!(
                    "UPDATE attempt SET retired=1,retired_at_ms=9 WHERE attempt_id='{a}'"
                ));
            }
            out.push(id);
        }
        out
    }

    /// The ids the SQL of `collectable` and of the live log targets give
    /// with the mark (`true`) and with the probe of `collection` (`false`).
    fn walks(&self, mark: bool) -> (Vec<String>, Vec<String>, Vec<String>) {
        let ids = |sql: String, args: Vec<rusqlite::types::Value>| {
            self.store
                .db
                .call(move |c| {
                    let mut s = c.prepare(&sql)?;
                    let rows =
                        s.query_map(rusqlite::params_from_iter(args), |r| r.get::<_, String>(0))?;
                    Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
                })
                .unwrap()
        };
        use rusqlite::types::Value as V;
        (
            ids(collectable_sql(true, mark), vec![V::Null, V::Integer(1000)]),
            ids(
                collectable_sql(true, mark),
                vec![V::Text("mini-b".into()), V::Integer(1000)],
            ),
            ids(
                live_log_targets_sql(true, true, mark),
                vec![V::Text("mini-a".into()), V::Null, V::Integer(1000)],
            ),
        )
    }

    fn marks_agree(&self) {
        let wrong: i64 = self
            .store
            .db
            .call(|c| {
                Ok(c.query_row(
                    "SELECT count(*) FROM attempt a WHERE a.collection_closed <>
                     EXISTS(SELECT 1 FROM collection c WHERE c.attempt_id=a.attempt_id AND c.closed_at_ms IS NOT NULL)",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(wrong, 0);
    }
}

#[test]
fn the_hot_walks_seek_their_indexes() {
    let f = fx();
    f.mix();
    f.store
        .db
        .call(|c| {
            c.execute_batch("ANALYZE")?;
            let collectable = plan(c, &collectable_sql(true, true));
            assert!(
                collectable
                    .iter()
                    .any(|l| l.contains("attempt_uncollected")),
                "{collectable:?}"
            );
            assert!(
                !collectable.iter().any(|l| l.contains("TEMP B-TREE")),
                "{collectable:?}"
            );
            no_full_scan(&collectable);
            let live = plan(c, &live_log_targets_sql(true, true, true));
            assert!(
                live.iter()
                    .any(|l| l.contains("attempt_live_log (worker_id=? AND attempt_id>?)")),
                "{live:?}"
            );
            no_full_scan(&live);
            let placed = plan(c, &super::placed_nonterminal_sql(true));
            assert!(
                placed.iter().any(|l| l.contains("attempt_worker_live")),
                "{placed:?}"
            );
            no_full_scan(&placed);
            Ok(())
        })
        .unwrap();
}

#[test]
fn the_member_of_an_attempt_on_a_worker_is_found_by_its_index() {
    // The SQL of `owner_in` and `attempt_row_exists`, as the worker store
    // has it.
    let source = include_str!("../worker.rs");
    for sql in [schema::WORKER_OWNER_SQL, schema::WORKER_ROW_EXISTS_SQL] {
        assert!(source.contains(sql), "{sql}");
    }
    let dir = crate::test_tmp::tempdir().unwrap();
    let w =
        crate::storage::WorkerStore::open(dir.path(), &WorkerId::parse("mini-a").unwrap()).unwrap();
    w.db.call(|c| {
        for sql in [schema::WORKER_OWNER_SQL, schema::WORKER_ROW_EXISTS_SQL] {
            let p = plan(c, sql);
            assert!(
                p.iter()
                    .any(|l| l.contains("worker_attempt_id (attempt_id=?)")),
                "{p:?}"
            );
            no_full_scan(&p);
        }
        Ok(())
    })
    .unwrap();
}

#[test]
fn the_mark_of_a_closed_collection_follows_the_collection_and_the_walks_agree() {
    let f = fx();
    let ids = f.mix();
    f.marks_agree();
    assert_eq!(f.walks(true), f.walks(false));
    let (all, _, live) = f.walks(true);
    assert!(!all.is_empty() && !live.is_empty());
    // Closed, reopened, deleted, and inserted closed.
    let open = ids[1].to_string();
    let closed = ids[2].to_string();
    let bare = ids[4].to_string();
    for step in [
        format!("UPDATE collection SET closed_at_ms=20,verdict='complete',acked_at_ms=20 WHERE attempt_id='{open}'"),
        format!("UPDATE collection SET closed_at_ms=NULL,verdict=NULL,acked_at_ms=NULL WHERE attempt_id='{closed}'"),
        format!("DELETE FROM collection WHERE attempt_id='{open}'"),
        format!("INSERT INTO collection(attempt_id,verdict,acked_at_ms,closed_at_ms,updated_at_ms) VALUES('{bare}','gave_up',21,21,21)"),
    ] {
        f.sql(&step);
        f.marks_agree();
        assert_eq!(f.walks(true), f.walks(false), "after {step}");
    }
    // The walks of the store give the same.
    let got: Vec<String> = f
        .store
        .collectable(None, 1000)
        .unwrap()
        .into_iter()
        .map(|c| c.record.attempt_id.to_string())
        .collect();
    assert_eq!(got, f.walks(false).0);
}

/// Takes the file back to the version before the mark (the later steps of
/// the rewind are run again on the next open).
fn rewind(f: &Fx) {
    f.store
        .db
        .write(|tx| {
            tx.execute_batch(schema::UNDO_PRUNE_STEP)?;
            tx.execute_batch(schema::UNDO_CAPTURE_STEP)?;
            tx.execute(
                "UPDATE schema_meta SET value='23' WHERE key='schema_version'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_file_of_an_older_version_is_read_as_it_is_and_its_marks_are_filled_on_migration() {
    let f = fx();
    f.mix();
    let expected = f.walks(false);
    let walked = |store: &CoordinatorStore| {
        let collectable: Vec<String> = store
            .collectable(None, 1000)
            .unwrap()
            .into_iter()
            .map(|c| c.record.attempt_id.to_string())
            .collect();
        let live: Vec<String> = store
            .query_live_log_targets(&WorkerId::parse("mini-a").unwrap(), None, 64)
            .unwrap()
            .into_iter()
            .map(|t| t.record.attempt_id.to_string())
            .collect();
        (collectable, live)
    };
    let now = walked(&f.store);
    assert_eq!(now.0, expected.0);
    rewind(&f);
    let Fx {
        _dir: dir,
        store,
        run,
    } = f;
    drop(store);
    // Read-only, the older file is read as it is.
    let ro = CoordinatorStore::open_read_only(dir.path()).unwrap();
    assert!(!ro.flags.collection_closed);
    assert_eq!(walked(&ro), now);
    assert!(ro.query_tasks(run.clone(), 64, None).unwrap().items.len() >= 24);
    assert!(ro.query_run(run.clone()).unwrap().is_some());
    ro.monitor_tasks(true).unwrap();
    ro.monitor_tasks(false).unwrap();
    drop(ro);
    // Migrated, every mark is filled from the collections.
    let store = CoordinatorStore::open(dir.path(), 50).unwrap();
    let f = Fx {
        _dir: dir,
        store,
        run,
    };
    f.marks_agree();
    let closed: i64 = f
        .store
        .db
        .call(|c| {
            Ok(c.query_row(
                "SELECT count(*) FROM attempt WHERE collection_closed=1",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert!(closed > 0);
    assert_eq!(walked(&f.store), now);
    assert_eq!(f.walks(true), expected);
}

#[test]
fn placed_work_is_found_from_the_live_attempts_among_many_runs_that_never_closed() {
    let f = fx();
    // Many failed runs stay open; their attempts ended.
    for _ in 0..30 {
        f.attempt("mini-a", true);
    }
    assert!(!f.store.has_placed_nonterminal_work().unwrap());
    let live = f.attempt("mini-b", false);
    assert!(f.store.has_placed_nonterminal_work().unwrap());
    // A retired live attempt is not current; the task is then unplaced,
    // which only the walk of every task counts.
    f.sql(&format!(
        "UPDATE attempt SET retired=1,retired_at_ms=9 WHERE attempt_id='{live}'"
    ));
    assert!(!f.store.has_placed_nonterminal_work().unwrap());
    assert!(f.store.has_nonterminal_runs().unwrap());
    // Both forms agree on a file without the boundary column as well.
    let old = super::placed_nonterminal_sql(false);
    let got: bool = f
        .store
        .db
        .call(move |c| Ok(c.query_row(&old, [], |r| r.get(0))?))
        .unwrap();
    assert!(!got);
}

#[test]
fn a_change_of_work_wakes_its_waiters_and_a_live_log_chunk_does_not() {
    let f = fx();
    let attempt = f.attempt("worker-a", false).to_string();
    let mut work = f.store.subscribe_work_changes();
    let mut any = f.store.subscribe_changes();
    work.borrow_and_update();
    any.borrow_and_update();
    // A chunk of a live log writes only its progress row.
    f.sql(&format!(
        "INSERT INTO collection_log(attempt_id,stream,updated_at_ms) VALUES('{attempt}','stdout',1)"
    ));
    assert!(any.has_changed().unwrap());
    assert!(!work.has_changed().unwrap());
    any.borrow_and_update();
    // An attempt that ends, a new run, a task: each wakes both.
    f.sql(&format!(
        "UPDATE attempt SET observation='unknown' WHERE attempt_id='{attempt}'"
    ));
    assert!(work.has_changed().unwrap());
    work.borrow_and_update();
    f.store
        .create_run(&RunId::generate(), None, None, &json!({}), 5)
        .unwrap();
    assert!(work.has_changed().unwrap());
    work.borrow_and_update();
    any.borrow_and_update();
    // A job that changes nothing wakes nobody.
    f.sql("UPDATE task SET created_at_ms=created_at_ms WHERE 0");
    assert!(!work.has_changed().unwrap());
    assert!(!any.has_changed().unwrap());
}

#[tokio::test]
async fn a_pass_that_finds_nothing_is_idle_and_one_with_an_ended_attempt_is_not() {
    use crate::coordinator::{Coordinator, CoordinatorConfig};
    use crate::results::{CollectConfig, ResultStore};
    let quiet = fx();
    let files = std::sync::Arc::new(ResultStore::open(&quiet._dir.path().join("results")).unwrap());
    let quiet = Coordinator::start(quiet.store, CoordinatorConfig::default()).unwrap();
    quiet
        .collect(&files, CollectConfig::default())
        .await
        .unwrap();
    assert!(quiet.collect_was_idle());

    let busy = fx();
    busy.attempt("worker-a", true);
    let files = std::sync::Arc::new(ResultStore::open(&busy._dir.path().join("results")).unwrap());
    let busy = Coordinator::start(busy.store, CoordinatorConfig::default()).unwrap();
    busy.collect(&files, CollectConfig::default())
        .await
        .unwrap();
    assert!(!busy.collect_was_idle());
}

#[test]
fn queries_are_answered_on_a_kept_read_only_handle_that_holds_no_read_open() {
    use crate::coordinator::{Coordinator, CoordinatorConfig};
    use crate::service::query::Query;
    let f = fx();
    f.attempt("worker-a", true);
    let run = f.run.clone();
    let coordinator = Coordinator::start(f.store, CoordinatorConfig::default()).unwrap();
    assert!(coordinator.kept_query_readers().is_empty());
    coordinator
        .answer_query(Query::Run { run_id: run })
        .unwrap();
    let kept = coordinator.kept_query_readers();
    assert_eq!(kept.len(), 1);
    for _ in 0..3 {
        coordinator
            .answer_query(Query::Runs {
                limit: 10,
                after: None,
            })
            .unwrap();
    }
    // The same connection answered every query.
    assert_eq!(coordinator.kept_query_readers(), kept);
    // No read transaction outlives a query: the owner checkpoints the whole
    // log while the handle stays open.
    let busy: i64 = coordinator
        .store()
        .db
        .call(|c| Ok(c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(busy, 0);
}
