use super::*;
use crate::ids::{CoordinatorId, WorkerId};

const ROOT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn store() -> (tempfile::TempDir, WorkerStore) {
    let dir = crate::test_tmp::tempdir().unwrap();
    let store = WorkerStore::open(dir.path(), &WorkerId::parse("w").unwrap()).unwrap();
    (dir, store)
}

fn attempt(dir: &tempfile::TempDir, state: &str) -> String {
    let db = rusqlite::Connection::open(dir.path().join("worker.db")).unwrap();
    crate::service::worker_service::tests::put_attempt(&db, &CoordinatorId::generate(), 1, state);
    db.query_row(
        "SELECT attempt_id FROM worker_attempt ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

/// Spec 25.7 (b) acceptance (i), both orders: a bind before the claim
/// leaves a reference and the claim fails; a claim before the bind leaves
/// `evicting`, and the bind answers that the root is not there.
#[test]
fn a_bind_and_a_claim_are_ordered_one_way_or_the_other() {
    let (dir, s) = store();
    s.toolchain_installed(ROOT, 1).unwrap();
    let a = attempt(&dir, "active");
    assert_eq!(s.toolchain_bind(ROOT, &a, 2).unwrap(), Bind::Bound);
    assert!(s.toolchain_claim(ROOT, None).unwrap().is_none());
    let b = attempt(&dir, "active");
    let db = rusqlite::Connection::open(dir.path().join("worker.db")).unwrap();
    db.execute("DELETE FROM toolchain_ref", []).unwrap();
    let claim = s.toolchain_claim(ROOT, None).unwrap();
    assert!(claim.is_some());
    assert_eq!(s.toolchain_bind(ROOT, &b, 3).unwrap(), Bind::Absent);
    assert!(!s.toolchain_referenced(ROOT).unwrap());
    // A builder does not install into a root that is being removed.
    assert!(!s.toolchain_hold_for_install(ROOT, "builder").unwrap());
    s.toolchain_forget(ROOT, claim).unwrap();
    assert!(s.toolchain_hold_for_install(ROOT, "builder").unwrap());
    assert!(s.toolchain_roots().unwrap().is_empty());
}

/// The reference of an attempt goes in the transaction that makes the
/// attempt terminal, and with its row; a terminal attempt binds nothing.
#[test]
fn an_attempt_reference_goes_when_the_attempt_ends_or_goes() {
    let (dir, s) = store();
    s.toolchain_installed(ROOT, 1).unwrap();
    let a = attempt(&dir, "active");
    assert_eq!(s.toolchain_bind(ROOT, &a, 2).unwrap(), Bind::Bound);
    let db = rusqlite::Connection::open(dir.path().join("worker.db")).unwrap();
    db.execute(
        "UPDATE worker_attempt SET state = 'terminal', termination_json = '{}', terminal_at_ms = 3 WHERE attempt_id = ?1",
        [&a],
    )
    .unwrap();
    assert!(!s.toolchain_referenced(ROOT).unwrap());
    let b = attempt(&dir, "active");
    assert_eq!(s.toolchain_bind(ROOT, &b, 2).unwrap(), Bind::Bound);
    db.execute("DELETE FROM worker_attempt WHERE attempt_id = ?1", [&b])
        .unwrap();
    assert!(!s.toolchain_referenced(ROOT).unwrap());
    let c = attempt(&dir, "terminal");
    assert_eq!(s.toolchain_bind(ROOT, &c, 2).unwrap(), Bind::Absent);
    assert!(!s.toolchain_referenced(ROOT).unwrap());
}

/// A consumer the worker has no attempt row for is a warm-up; its
/// reference goes when it is released.
#[test]
fn a_warm_up_reference_holds_until_released() {
    let (_dir, s) = store();
    s.toolchain_installed(ROOT, 1).unwrap();
    assert_eq!(s.toolchain_bind(ROOT, "warm", 5).unwrap(), Bind::Bound);
    assert_eq!(s.toolchain_holders("warmup").unwrap(), vec!["warm"]);
    assert!(s.toolchain_claim(ROOT, None).unwrap().is_none());
    s.toolchain_release("warmup", "warm").unwrap();
    assert_eq!(s.toolchain_roots().unwrap()[0].last_used_ms, 5);
    assert!(
        s.toolchain_claim(ROOT, Some(5)).unwrap().is_none(),
        "used at 5"
    );
    assert!(s.toolchain_claim(ROOT, Some(6)).unwrap().is_some());
}

/// The roots on disk before these tables get rows once; a second call does
/// nothing (a root removed since does not come back).
#[test]
fn the_roots_found_at_the_first_start_get_rows_once() {
    let (_dir, s) = store();
    assert!(!s.toolchain_roots_seeded().unwrap());
    assert!(s.seed_toolchain_roots(vec![ROOT.into()], 7).unwrap());
    assert!(s.toolchain_roots_seeded().unwrap());
    let claim = s.toolchain_claim(ROOT, None).unwrap();
    assert!(claim.is_some());
    s.toolchain_forget(ROOT, claim).unwrap();
    assert!(!s.seed_toolchain_roots(vec![ROOT.into()], 8).unwrap());
    assert!(s.toolchain_roots().unwrap().is_empty());
}

/// A remover forgets, unclaims and recognizes only the claim it read: once
/// the root was forgotten, installed again and claimed again, the old number
/// changes nothing, and numbers are never given twice.
#[test]
fn a_claim_is_forgotten_or_unclaimed_only_by_its_own_number() {
    let (_dir, s) = store();
    s.toolchain_installed(ROOT, 1).unwrap();
    let old = s.toolchain_claim(ROOT, None).unwrap();
    assert!(s.toolchain_claimed(ROOT, old).unwrap());
    s.toolchain_forget(ROOT, old).unwrap();
    s.toolchain_installed(ROOT, 2).unwrap();
    let new = s.toolchain_claim(ROOT, None).unwrap();
    assert_ne!(old, new);
    assert!(!s.toolchain_claimed(ROOT, old).unwrap());
    assert!(s.toolchain_claimed(ROOT, new).unwrap());
    s.toolchain_forget(ROOT, old).unwrap();
    s.toolchain_unclaim(ROOT, old, 9).unwrap();
    let rows = s.toolchain_roots().unwrap();
    assert!(rows[0].evicting);
    assert_eq!(rows[0].claim, new);
    assert_eq!(s.toolchain_status().unwrap().evict_failures, 0);
    // The claim an older binary made has no number, and is the one of `None`.
    s.toolchain_unclaim(ROOT, new, 9).unwrap();
    let db = rusqlite::Connection::open(_dir.path().join("worker.db")).unwrap();
    db.execute(
        "UPDATE toolchain_root SET state = 'evicting', claim = NULL",
        [],
    )
    .unwrap();
    assert!(!s.toolchain_claimed(ROOT, new).unwrap());
    assert!(s.toolchain_claimed(ROOT, None).unwrap());
    s.toolchain_forget(ROOT, None).unwrap();
    assert!(s.toolchain_roots().unwrap().is_empty());
}

/// A modified root bound by consumers of one hand-off: the references of
/// the peers the caller names do not hold it and go with the claim; any
/// other reference holds it, and then the peers keep theirs.
#[test]
fn a_modified_claim_drops_the_named_peers_and_is_held_by_any_other() {
    let (dir, s) = store();
    s.toolchain_installed(ROOT, 1).unwrap();
    let (a, b, c) = (
        attempt(&dir, "preparing"),
        attempt(&dir, "preparing"),
        attempt(&dir, "active"),
    );
    for x in [&a, &b, &c] {
        assert_eq!(s.toolchain_bind(ROOT, x, 2).unwrap(), Bind::Bound);
    }
    assert_eq!(
        s.toolchain_claim_modified(ROOT, &a, vec![b.clone()])
            .unwrap(),
        ModifiedClaim::Held
    );
    assert!(s.toolchain_holders("attempt").unwrap().contains(&b));
    s.toolchain_unbind(ROOT, &c).unwrap();
    let ModifiedClaim::Claimed { claim, templates } = s
        .toolchain_claim_modified(ROOT, &a, vec![b.clone()])
        .unwrap()
    else {
        panic!("not claimed")
    };
    assert!(templates.is_empty());
    assert!(!s.toolchain_referenced(ROOT).unwrap());
    assert!(s.toolchain_claimed(ROOT, Some(claim)).unwrap());
}
