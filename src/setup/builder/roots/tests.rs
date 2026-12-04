use super::*;
use crate::ids::CoordinatorId;

const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const DAY: u64 = 24 * 3600 * 1000;

struct NoWorkspace;
impl BuilderWorkspaces for NoWorkspace {
    fn create(&self, _: &AttemptId, _: &AttemptPayload) -> Result<Workspace, ApiError> {
        panic!("unexpected workspace")
    }
    fn remove(&self, _: &Workspace) -> Result<(), ApiError> {
        panic!("unexpected workspace cleanup")
    }
}

struct Fixture {
    _temp: tempfile::TempDir,
    state: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = crate::test_tmp::tempdir().unwrap();
        let state = std::fs::canonicalize(temp.path()).unwrap().join("state");
        private_dir(&state).unwrap();
        private_dir(&state.join("toolchains")).unwrap();
        Self { _temp: temp, state }
    }
    /// A root installed with its receipt (as an install leaves it).
    fn root(&self, identity: &str) -> PathBuf {
        let root = self.state.join("toolchains").join(identity);
        private_dir(&root).unwrap();
        private_dir(&root.join("bin")).unwrap();
        std::fs::write(root.join("bin/node"), b"tool").unwrap();
        std::fs::write(root.join("receipt.json"), b"{}").unwrap();
        root
    }
    fn open(&self) -> Arc<Setups> {
        let cfg = SetupConfig::new(
            self.state.clone(),
            crate::ids::WorkerId::parse("w-roots").unwrap(),
            "/bin/sh".into(),
        );
        let s = Setups::open(cfg, Arc::new(NoWorkspace)).unwrap();
        // What the agent's first tick does (on its own thread there).
        s.db();
        s.roots_pass(platform::wall_ms());
        s
    }
    fn db(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.state.join("worker.db")).unwrap()
    }
    /// The root was last used `days` days before `now`.
    fn used(&self, identity: &str, at_ms: u64) {
        self.db()
            .execute(
                "UPDATE toolchain_root SET last_used_ms = ?2 WHERE identity = ?1",
                rusqlite::params![identity, at_ms as i64],
            )
            .unwrap();
    }
    fn rows(&self) -> Vec<String> {
        let db = self.db();
        let mut stmt = db
            .prepare("SELECT identity FROM toolchain_root ORDER BY identity")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }
    fn attempt(&self, state: &str) -> AttemptId {
        let db = self.db();
        crate::service::worker_service::tests::put_attempt(
            &db,
            &CoordinatorId::generate(),
            1,
            state,
        );
        let id: String = db
            .query_row(
                "SELECT attempt_id FROM worker_attempt ORDER BY rowid DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        AttemptId::parse(&id).unwrap()
    }
}

fn plan_of(s: &Setups, identity: &str) -> PathBuf {
    s.toolchains().join(identity)
}

/// Spec 25.7 (b) acceptance (vii): a root installed before these tables (a
/// receipt and no row) gets a `live` row at the first start, is bound
/// without being installed again, and goes when unused for 14 days; a root
/// without a receipt gets no row.
#[test]
fn a_root_from_before_gets_a_row_at_the_first_start_and_goes_when_unused() {
    let f = Fixture::new();
    let root = f.root(A);
    let partial = f.state.join("toolchains").join(B);
    private_dir(&partial).unwrap();
    let s = f.open();
    assert_eq!(f.rows(), vec![A.to_string()]);
    let warm = AttemptId::generate();
    assert!(
        s.db()
            .as_ref()
            .unwrap()
            .toolchain_bind(A, warm.as_str(), 1)
            .unwrap()
            == crate::storage::Bind::Bound
    );
    s.release_warmup_roots(&warm);
    let now = platform::wall_ms();
    assert!(s.roots_pass(now).removed.is_empty(), "used just now");
    f.used(A, now - 15 * DAY);
    assert_eq!(s.roots_pass(now).removed, vec![A.to_string()]);
    assert!(!root.exists());
    assert!(f.rows().is_empty());
    assert!(
        partial.exists(),
        "not a root with a receipt: not ours to judge"
    );
}

/// Spec 25.7 (b) acceptance (ii): a root an attempt that is not terminal,
/// a running builder, a warm-up or a template references stays, however
/// old; each alone.
#[test]
fn a_referenced_root_stays_for_each_kind_of_holder() {
    let f = Fixture::new();
    let root = f.root(A);
    let s = f.open();
    let db = s.db().unwrap();
    let now = platform::wall_ms();
    let old = now - 30 * DAY;
    let check = |what: &str| {
        f.used(A, old);
        assert!(s.roots_pass(now).removed.is_empty(), "{what}");
        assert!(root.exists(), "{what}");
    };
    // An attempt: until it is terminal.
    let a = f.attempt("active");
    // Accepted after the first start: held by its reference alone.
    f.db()
        .execute(
            "UPDATE worker_attempt SET accepted_at_ms = ?1",
            [now as i64],
        )
        .unwrap();
    assert_eq!(
        db.toolchain_bind(A, a.as_str(), now).unwrap(),
        crate::storage::Bind::Bound
    );
    check("attempt");
    f.db()
        .execute(
            "UPDATE worker_attempt SET state = 'terminal', termination_json = '{}', terminal_at_ms = 1 WHERE attempt_id = ?1",
            [a.as_str()],
        )
        .unwrap();
    // A builder: while its directory is there.
    let builder = BuilderId::generate();
    private_dir(&s.cfg.builders().join(builder.as_str())).unwrap();
    assert!(s.add_root_refs(vec![A.into()], "builder", builder.as_str()));
    check("builder");
    std::fs::remove_dir(s.cfg.builders().join(builder.as_str())).unwrap();
    // A warm-up: until it is released.
    let warm = AttemptId::generate();
    assert_eq!(
        db.toolchain_bind(A, warm.as_str(), now).unwrap(),
        crate::storage::Bind::Bound
    );
    check("warm-up");
    s.release(&warm);
    // A template: while it is in the store.
    let template = s.store.root_for_test().join("tpl");
    private_dir(&template).unwrap();
    std::fs::write(template.join("receipt.json"), b"{}").unwrap();
    assert!(s.add_root_refs(vec![A.into()], "template", "tpl"));
    check("template");
    std::fs::remove_file(template.join("receipt.json")).unwrap();
    f.used(A, old);
    assert_eq!(s.roots_pass(now).removed, vec![A.to_string()]);
    assert!(!root.exists());
}

/// Spec 25.7 (b) acceptance (iii): a removal claimed and then cut short
/// (the root still there, the row `evicting`) is finished at the next start.
#[test]
fn a_removal_cut_short_is_finished_at_the_next_start() {
    let f = Fixture::new();
    let root = f.root(A);
    drop(f.open());
    assert!(crate::storage::WorkerStore::open(
        &f.state,
        &crate::ids::WorkerId::parse("w-roots").unwrap()
    )
    .unwrap()
    .toolchain_claim(A, None)
    .unwrap()
    .is_some());
    // A bind meanwhile treats the root as not there.
    let s = f.open();
    assert!(!root.exists());
    assert!(f.rows().is_empty());
    assert_eq!(
        s.bind_root(&AttemptId::generate(), &plan_of(&s, A)),
        RootBind::Absent
    );
}

/// Spec 25.7 (b) acceptance (iv) and (vi): a builder directory with no
/// reference row (a version that records none, or a builder whose helper
/// may still run: its directory is removed only after its supervisor
/// confirmed every process it started stopped) stops every removal; once
/// it is gone, the next pass goes on.
#[test]
fn a_builder_directory_without_references_holds_every_removal() {
    let f = Fixture::new();
    let root = f.root(A);
    let s = f.open();
    let now = platform::wall_ms();
    f.used(A, now - 30 * DAY);
    let old_builder = s.cfg.builders().join("01OLDBUILDER");
    private_dir(&old_builder).unwrap();
    assert_eq!(s.roots_pass(now).held, Some("builder_without_references"));
    assert!(root.exists());
    std::fs::remove_dir(&old_builder).unwrap();
    assert_eq!(s.roots_pass(now).removed, vec![A.to_string()]);
}

/// Spec 25.7 (b) acceptance (vi): the reference of a builder stays while
/// its directory does (its helper may outlive a killed supervisor until the
/// recovery confirms it stopped) and goes at the first pass after.
#[test]
fn a_builder_reference_goes_only_after_its_directory() {
    let f = Fixture::new();
    let root = f.root(A);
    let s = f.open();
    let now = platform::wall_ms();
    f.used(A, now - 30 * DAY);
    let builder = BuilderId::generate();
    private_dir(&s.cfg.builders().join(builder.as_str())).unwrap();
    assert!(s.hold_root_for_install(&builder, &plan_of(&s, A)).is_ok());
    for _ in 0..2 {
        assert!(s.roots_pass(now).removed.is_empty());
        assert!(root.exists());
    }
    std::fs::remove_dir(s.cfg.builders().join(builder.as_str())).unwrap();
    assert_eq!(s.roots_pass(now).removed, vec![A.to_string()]);
}

/// Spec 25.7 (b) acceptance (v): unused for 14 days goes, used within them
/// stays; over 20 GiB of measured roots, the least recently used
/// unreferenced one goes, one per pass.
#[test]
fn fourteen_days_and_twenty_gib() {
    let f = Fixture::new();
    f.root(A);
    f.root(B);
    let s = f.open();
    let now = platform::wall_ms();
    f.used(A, now - 13 * DAY);
    f.used(B, now - 12 * DAY);
    assert!(s.roots_pass(now).removed.is_empty());
    assert_eq!(f.rows().len(), 2);
    // Measured: small, nothing goes.
    assert!(s.roots_pass(now).removed.is_empty());
    let db = s.db().unwrap();
    db.toolchain_set_bytes(A, Some(11 << 30), now).unwrap();
    db.toolchain_set_bytes(B, Some(10 << 30), now).unwrap();
    assert_eq!(s.roots_pass(now).removed, vec![A.to_string()]);
    assert_eq!(f.rows(), vec![B.to_string()]);
    assert!(s.roots_pass(now).removed.is_empty(), "10 GiB is within");
    f.used(B, now - 15 * DAY);
    assert_eq!(s.roots_pass(now).removed, vec![B.to_string()]);
}

/// 25.1 principle 8: nothing goes while an upgrade is on trial.
#[test]
fn nothing_goes_on_trial() {
    let f = Fixture::new();
    let root = f.root(A);
    let s = f.open();
    let now = platform::wall_ms();
    f.used(A, now - 30 * DAY);
    crate::worker::control::begin_trial(&f.state).unwrap();
    assert_eq!(s.roots_pass(now).held, Some("trial"));
    assert!(root.exists());
    crate::worker::control::end_trial(&f.state).unwrap();
    assert_eq!(s.roots_pass(now).removed, vec![A.to_string()]);
}

/// The roots a setup builder or template runs from are read off the
/// environment of its execution binding.
#[test]
fn the_roots_of_a_binding_are_those_on_its_paths() {
    let toolchains = Path::new("/state/toolchains");
    let env = BTreeMap::from([
        (
            "PATH".to_string(),
            format!("/state/toolchains/{A}/bin:/usr/bin:/state/toolchains/{B}/x/bin"),
        ),
        (
            "OTHER".to_string(),
            "/state/toolchains/short/bin".to_string(),
        ),
    ]);
    assert_eq!(
        roots_in(&env, toolchains),
        vec![A.to_string(), B.to_string()]
    );
}

/// An attempt accepted before the first start with these tables bound its
/// roots without a reference: nothing goes until it is terminal.
#[test]
fn an_attempt_from_before_the_tables_holds_every_removal() {
    let f = Fixture::new();
    let root = f.root(A);
    let a = {
        drop(
            crate::storage::WorkerStore::open(
                &f.state,
                &crate::ids::WorkerId::parse("w-roots").unwrap(),
            )
            .unwrap(),
        );
        f.attempt("active")
    };
    let s = f.open();
    let now = platform::wall_ms();
    f.used(A, now - 30 * DAY);
    assert_eq!(s.roots_pass(now).held, Some("attempt_from_before"));
    assert!(root.exists());
    f.db()
        .execute(
            "UPDATE worker_attempt SET state = 'terminal', termination_json = '{}', terminal_at_ms = 1 WHERE attempt_id = ?1",
            [a.as_str()],
        )
        .unwrap();
    assert_eq!(s.roots_pass(now).removed, vec![A.to_string()]);
}

/// Review M1: a worker DB that cannot be opened is not remembered as none:
/// meanwhile nothing is bound, installed into or removed, and the next use
/// opens it.
#[test]
fn a_database_that_cannot_be_opened_is_opened_again_later() {
    let f = Fixture::new();
    f.root(A);
    let blocker = f.state.join("worker.db");
    private_dir(&blocker).unwrap();
    let cfg = SetupConfig::new(
        f.state.clone(),
        crate::ids::WorkerId::parse("w-roots").unwrap(),
        "/bin/sh".into(),
    );
    let s = Setups::open(cfg, Arc::new(NoWorkspace)).unwrap();
    assert!(s.db().is_none());
    let a = AttemptId::generate();
    assert_eq!(s.bind_root(&a, &plan_of(&s, A)), RootBind::NoDatabase);
    assert!(s
        .hold_root_for_install(&BuilderId::generate(), &plan_of(&s, A))
        .is_err());
    assert!(!s.add_root_refs(vec![A.into()], "builder", "b"));
    assert_eq!(s.roots_pass(platform::wall_ms()).held, Some("no_database"));
    std::fs::remove_dir(&blocker).unwrap();
    assert!(s.db().is_some());
    assert_eq!(s.bind_root(&a, &plan_of(&s, A)), RootBind::Bound);
}

/// Review M3: a removal that fails in a way waiting does not cure puts the
/// root back (used now, so it is not picked again at once), is counted for
/// `doctor`, and the passes go on to remove the others.
#[test]
fn a_removal_that_fails_puts_the_root_back_and_the_passes_go_on() {
    let f = Fixture::new();
    let a = f.root(A);
    let b = f.root(B);
    let s = f.open();
    let now = platform::wall_ms();
    f.used(A, now - 31 * DAY);
    f.used(B, now - 30 * DAY);
    // Group-writable: `unsafe_private_directory`, every time.
    std::fs::set_permissions(&a, std::fs::Permissions::from_mode(0o770)).unwrap();
    assert!(s.roots_pass(now).removed.is_empty());
    let db = s.db().unwrap();
    let rows = db.toolchain_roots().unwrap();
    let row = rows.iter().find(|r| r.identity == A).unwrap();
    assert!(!row.evicting, "back to live");
    assert!(row.last_used_ms >= now);
    assert_eq!(db.toolchain_status().unwrap().evict_failures, 1);
    assert_eq!(
        doctor_notices(&f.state, &wid(), now).len(),
        1,
        "{:?}",
        doctor_notices(&f.state, &wid(), now)
    );
    assert_eq!(s.roots_pass(now).removed, vec![B.to_string()]);
    assert!(a.exists() && !b.exists());
    assert_eq!(db.toolchain_status().unwrap().evict_failures, 0);
    std::fs::set_permissions(&a, std::fs::Permissions::from_mode(0o700)).unwrap();
}

/// Review M4: a builder or template references only roots that are `live`;
/// one being removed fails the reference and adds none.
#[test]
fn references_are_refused_on_a_root_being_removed() {
    let f = Fixture::new();
    f.root(A);
    f.root(B);
    let s = f.open();
    let db = s.db().unwrap();
    assert!(db.toolchain_claim(A, None).unwrap().is_some());
    assert!(!s.add_root_refs(vec![B.into(), A.into()], "builder", "b1"));
    assert!(!db.toolchain_referenced(B).unwrap(), "none of them");
    assert!(s.add_root_refs(vec![B.into()], "builder", "b1"));
    assert!(db.toolchain_referenced(B).unwrap());
}

/// Review L1: a state directory reached through a link (macOS `/var`) still
/// finds the roots on a binding's paths, which are canonical.
#[test]
fn a_linked_state_directory_finds_the_roots_of_a_binding() {
    let temp = crate::test_tmp::tempdir().unwrap();
    let base = std::fs::canonicalize(temp.path()).unwrap();
    let real = base.join("real");
    private_dir(&real.join("toolchains")).unwrap();
    std::os::unix::fs::symlink(&real, base.join("link")).unwrap();
    let cfg = SetupConfig::new(
        base.join("link"),
        crate::ids::WorkerId::parse("w-roots").unwrap(),
        "/bin/sh".into(),
    );
    let s = Setups::open(cfg, Arc::new(NoWorkspace)).unwrap();
    let canonical = s.private_tool_root().unwrap();
    let env = BTreeMap::from([(
        "PATH".to_string(),
        format!("{}/{A}/bin:/usr/bin", canonical.display()),
    )]);
    assert_eq!(roots_in(&env, &s.toolchains()), vec![A.to_string()]);
}

/// Review L4: a root that cannot be measured is stamped too, so the next
/// pass measures another; a root an installer holds is not measured.
#[test]
fn an_unmeasurable_root_does_not_keep_the_others_unmeasured() {
    let f = Fixture::new();
    let a = f.root(A);
    f.root(B);
    let s = f.open();
    let now = platform::wall_ms();
    f.used(A, now - 2 * DAY);
    f.used(B, now - DAY);
    let db = s.db().unwrap();
    let bytes = |id: &str| {
        db.toolchain_roots()
            .unwrap()
            .into_iter()
            .find(|r| r.identity == id)
            .unwrap()
    };
    // Measured by the first pass of `open`: not any more.
    f.db()
        .execute(
            "UPDATE toolchain_root SET bytes = NULL, measured_ms = NULL",
            [],
        )
        .unwrap();
    std::fs::set_permissions(a.join("bin"), std::fs::Permissions::from_mode(0o000)).unwrap();
    s.roots_pass(now);
    s.roots_pass(now + 1);
    std::fs::set_permissions(a.join("bin"), std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(bytes(A).bytes, None);
    assert!(bytes(A).measured_ms.is_some());
    assert!(bytes(B).bytes.is_some(), "B was measured at the next pass");
}

/// Review L3: a pass that keeps stopping for the same reason for an hour is
/// told by `doctor`, naming the reason; a missing builders directory is no
/// builder.
#[test]
fn a_pass_that_keeps_stopping_is_told_by_doctor() {
    let f = Fixture::new();
    f.root(A);
    let s = f.open();
    let now = platform::wall_ms();
    let _ = std::fs::remove_dir(s.cfg.builders());
    assert_eq!(s.roots_pass(now).held, None, "no builders directory");
    private_dir(&s.cfg.builders().join("01OLDBUILDER")).unwrap();
    let then = now - 2 * 3600 * 1000;
    assert_eq!(s.roots_pass(then).held, Some("builder_without_references"));
    assert_eq!(s.roots_pass(now).held, Some("builder_without_references"));
    let notices = doctor_notices(&f.state, &wid(), now);
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(
        notices[0].contains("setup builder directory"),
        "{notices:?}"
    );
    assert!(!notices[0].contains(f.state.to_str().unwrap()), "no paths");
    std::fs::remove_dir(s.cfg.builders().join("01OLDBUILDER")).unwrap();
    s.roots_pass(now);
    assert!(doctor_notices(&f.state, &wid(), now).is_empty());
}

fn flight_of(refs: &[&str]) -> Flight {
    Flight {
        key: "tool:k".into(),
        attempt_id: AttemptId::generate(),
        refs: refs.iter().map(|r| r.to_string()).collect(),
        end: None,
        kind: BuilderKind::ToolInstall,
        stop: false,
        root: None,
        closed: false,
    }
}

fn holders(f: &Fixture, identity: &str) -> Vec<String> {
    let db = f.db();
    let mut stmt = db
        .prepare("SELECT holder FROM toolchain_ref WHERE identity = ?1 ORDER BY holder")
        .unwrap();
    stmt.query_map([identity], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// Review L-a: a consumer that joins between the hand-off and the end of the
/// builder is bound before the builder's reference goes, and none joins
/// after that.
#[test]
fn a_consumer_joining_after_the_hand_off_is_bound_before_the_builders_reference_goes() {
    let f = Fixture::new();
    f.root(A);
    let s = f.open();
    let id = BuilderId::generate();
    let (first, late, later) = ("att-1/tool:k", "att-2/tool:k", "att-3/tool:k");
    {
        let mut inner = lock(&s.inner);
        inner.flights.insert(id.clone(), flight_of(&[first]));
        inner.by_key.insert("tool:k".into(), id.clone());
        for c in [first, late, later] {
            inner.consumers.insert(c.into(), Consumer::default());
        }
    }
    s.hold_root_for_install(&id, &plan_of(&s, A)).unwrap();
    s.hand_off_root(&id, &plan_of(&s, A));
    assert_eq!(
        holders(&f, A),
        vec!["att-1".to_string(), id.as_str().into()]
    );
    // Joins after the hand-off, before the builder's reference goes.
    assert!(Setups::join_tool(&mut lock(&s.inner), "tool:k", late));
    s.release_tool_roots(&id);
    assert_eq!(holders(&f, A), vec!["att-1".to_string(), "att-2".into()]);
    // The builder's references are gone: nobody else joins this flight.
    assert!(Setups::join_tool(&mut lock(&s.inner), "tool:k", later));
    assert!(!lock(&s.inner).flights[&id].refs.contains(later));
}

/// Review L-c: while the worker DB cannot be opened a tool preparation waits,
/// and after the builders' deadline it fails naming the DB; `doctor` says the
/// DB cannot be opened.
#[test]
fn a_tool_preparation_fails_when_the_database_never_opens() {
    let f = Fixture::new();
    f.root(A);
    std::fs::write(f.state.join("worker.db"), b"not a database").unwrap();
    let cfg = SetupConfig::new(
        f.state.clone(),
        crate::ids::WorkerId::parse("w-roots").unwrap(),
        "/bin/sh".into(),
    );
    let deadline = cfg.deadline_ms;
    let s = Setups::open(cfg, Arc::new(NoWorkspace)).unwrap();
    assert!(s.db().is_none());
    assert_eq!(s.database_wait(1_000), None, "waiting");
    assert_eq!(s.database_wait(1_000 + deadline - 1), None, "still waiting");
    let why = s.database_wait(1_000 + deadline).expect("failed");
    assert!(why.contains("worker.db"), "{why}");
    let notices = doctor_notices(&f.state, &wid(), platform::wall_ms());
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].contains("worker database"), "{notices:?}");
    assert!(!notices[0].contains(f.state.to_str().unwrap()), "no paths");
}

/// Review L-d: a hand-off that cannot be written is counted for `doctor`, and
/// the count goes with the next one that is written.
#[test]
fn a_failed_hand_off_is_counted_and_cleared_by_the_next_that_works() {
    let f = Fixture::new();
    f.root(A);
    let s = f.open();
    let db = s.db().unwrap();
    s.count_failed_hand_off(db, A);
    s.count_failed_hand_off(db, A);
    let notices = doctor_notices(&f.state, &wid(), platform::wall_ms());
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].contains("2 hand-off"), "{notices:?}");
    db.toolchain_bind_all(A, vec!["att-1".into()], platform::wall_ms())
        .unwrap();
    assert!(doctor_notices(&f.state, &wid(), platform::wall_ms()).is_empty());
}

fn wid() -> crate::ids::WorkerId {
    crate::ids::WorkerId::parse("w-roots").unwrap()
}

/// Review round 3: a database of another worker is the one the worker
/// refuses to open, and `doctor` says so.
#[test]
fn doctor_says_a_database_of_another_worker_cannot_be_opened() {
    let f = Fixture::new();
    f.root(A);
    let _s = f.open();
    assert!(doctor_notices(&f.state, &wid(), platform::wall_ms()).is_empty());
    let other = crate::ids::WorkerId::parse("w-other").unwrap();
    let notices = doctor_notices(&f.state, &other, platform::wall_ms());
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].contains("worker database"), "{notices:?}");
}

/// A removal claimed and not done (its remover found `install.lock` busy,
/// or crashed between the claim and forgetting the row) leaves the row
/// `evicting`. A new installer for that root makes its directory before
/// it may reference the root; that directory does not hold the pass that
/// finishes the removal, and the installer finishes it itself while it
/// waits, then references the root and goes on.
#[test]
fn a_removal_left_claimed_is_finished_for_the_installer_waiting_for_it() {
    let f = Fixture::new();
    let root = f.root(A);
    let s = f.open();
    f.db()
        .execute(
            "UPDATE toolchain_root SET state = 'evicting' WHERE identity = ?1",
            [A],
        )
        .unwrap();
    // The pass, while the installer waits with its directory made.
    let id = BuilderId::generate();
    let dir = s.cfg.builders().join(id.as_str());
    let holding = Holding::begin(&s, &id);
    private_dir(&dir).unwrap();
    assert_eq!(
        s.roots_pass(platform::wall_ms()).removed,
        vec![A.to_string()]
    );
    assert!(!root.exists());
    assert!(f.rows().is_empty());
    drop(holding);
    std::fs::remove_dir(&dir).unwrap();
    // Without the pass: the waiting installer finishes the removal itself.
    let root = f.root(A);
    s.root_installed(&root);
    f.db()
        .execute(
            "UPDATE toolchain_root SET state = 'evicting' WHERE identity = ?1",
            [A],
        )
        .unwrap();
    let id = BuilderId::generate();
    let holding = Holding::begin(&s, &id);
    private_dir(&s.cfg.builders().join(id.as_str())).unwrap();
    assert_eq!(s.hold_root_for_install(&id, &root), Ok(()));
    drop(holding);
    assert!(!root.exists());
    assert!(f.rows().is_empty());
    assert_eq!(holders(&f, A), vec![id.to_string()]);
    // Once its reference is written, an installer's directory is an
    // ordinary one: with no reference it holds the removals again.
    let other = s.cfg.builders().join("01OTHERBUILDER");
    private_dir(&other).unwrap();
    assert_eq!(
        s.roots_pass(platform::wall_ms()).held,
        Some("builder_without_references")
    );
}

/// Review of the repair (1): a remover that read a claim and comes late (the
/// root was removed, installed again and is in use) renames nothing: the new
/// install keeps its directory and its `live` row, and nothing counts as a
/// failed removal. Nor does it take a new claim of the same root.
#[test]
fn a_late_remover_leaves_the_install_made_since_alone() {
    let f = Fixture::new();
    let root = f.root(A);
    let s = f.open();
    let db = s.db().unwrap();
    let stale = db.toolchain_claim(A, None).unwrap();
    assert!(stale.is_some());
    // Another remover finishes it, an installer installs again, a task binds.
    assert_eq!(s.evict_claimed(db, A, stale, platform::wall_ms()), Ok(true));
    assert!(!root.exists());
    f.root(A);
    db.toolchain_installed(A, platform::wall_ms()).unwrap();
    let task = f.attempt("active");
    assert_eq!(s.bind_root(&task, &plan_of(&s, A)), RootBind::Bound);
    let _remover = s.remover().unwrap();
    assert_eq!(
        s.evict_claimed(db, A, stale, platform::wall_ms()),
        Ok(false)
    );
    assert!(root.join("receipt.json").exists());
    let rows = db.toolchain_roots().unwrap();
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].evicting);
    assert!(db.toolchain_referenced(A).unwrap());
    assert_eq!(db.toolchain_status().unwrap().evict_failures, 0);
    // Claimed again by another: still not the late one's.
    s.release_consumer_root(&task, A);
    let again = db.toolchain_claim(A, None).unwrap();
    assert_eq!(
        s.evict_claimed(db, A, stale, platform::wall_ms()),
        Ok(false)
    );
    assert!(root.exists());
    assert_eq!(db.toolchain_roots().unwrap()[0].claim, again);
}

/// Review of the repair (2): removals that overlap (the root is gone when
/// the second comes) are one removal: the row is forgotten, never put back
/// to `live`, and nothing counts as a failure. Only the one that renamed the
/// root or forgot its row says it removed it: one that comes after both
/// removed nothing, and leaves the count of failed removals alone.
#[test]
fn a_removal_that_finds_the_root_gone_forgets_it_and_never_unclaims() {
    let f = Fixture::new();
    let root = f.root(A);
    f.root(B);
    let s = f.open();
    let db = s.db().unwrap();
    let claim = db.toolchain_claim(A, None).unwrap();
    assert_eq!(
        crate::toolchain::adapters::evict_root(&s.toolchains(), A, || true),
        Ok(true)
    );
    assert!(!root.exists());
    assert_eq!(
        crate::toolchain::adapters::evict_root(&s.toolchains(), A, || true),
        Ok(false),
        "gone already: not removed by this call"
    );
    assert!(f.rows().iter().any(|r| r == A), "not forgotten yet");
    assert_eq!(s.evict_claimed(db, A, claim, platform::wall_ms()), Ok(true));
    assert!(!f.rows().iter().any(|r| r == A));
    assert_eq!(db.toolchain_status().unwrap().evict_failures, 0);
    // A failed removal of another root is counted; the late one is not a
    // removal and does not clear it.
    let other = db.toolchain_claim(B, None).unwrap();
    db.toolchain_unclaim(B, other, platform::wall_ms()).unwrap();
    assert_eq!(db.toolchain_status().unwrap().evict_failures, 1);
    assert_eq!(
        s.evict_claimed(db, A, claim, platform::wall_ms()),
        Ok(false)
    );
    assert_eq!(db.toolchain_status().unwrap().evict_failures, 1);
}

/// A pass that finds another remover at work (a consumer discarding a
/// modified root, an installer finishing a removal) does nothing and does
/// not count as a pass: the tick's stamp is put back, so the next tick runs
/// one instead of waiting [`PASS_EVERY_MS`]. A pass that ran keeps it.
#[test]
fn a_pass_that_finds_another_remover_does_not_count() {
    let f = Fixture::new();
    let s = f.open();
    let remover = s.remover().unwrap();
    let stamp = platform::monotonic_ms().max(1);
    s.last_roots_pass.store(stamp, Ordering::SeqCst);
    let pass = s.tick_pass(stamp, 0, platform::wall_ms());
    assert_eq!(pass.held, Some(REMOVER_BUSY));
    assert_eq!(s.last_roots_pass.load(Ordering::SeqCst), 0);
    // Never recorded for `doctor`: the pass did not run.
    assert_ne!(
        s.db()
            .unwrap()
            .toolchain_status()
            .unwrap()
            .held
            .map(|h| h.0),
        Some(REMOVER_BUSY.to_string())
    );
    drop(remover);
    s.last_roots_pass.store(stamp, Ordering::SeqCst);
    let pass = s.tick_pass(stamp, 0, platform::wall_ms());
    assert_ne!(pass.held, Some(REMOVER_BUSY));
    assert_eq!(s.last_roots_pass.load(Ordering::SeqCst), stamp);
}
