//! Acceptance tests of the deleting pass of received sources (spec 25.8 5b
//! (d), (g)).
use super::deletion::set_fault;
use super::deletion::GC_FAILS_MAX;
use super::*;
use crate::source::{capture, CaptureParams, SourceRequest};
use local_ci::source::SourceManifest as CiManifest;
use std::cell::RefCell;
use std::collections::BTreeMap;

/// The age limit in these tests (14 days in production).
const AGE: u64 = 1_000;
/// "Now" of the trusted clock in these tests.
const NOW: u64 = 1_000_000;

struct Env {
    root: tempfile::TempDir,
    parent: SourceStore,
    receiver: SourceStore,
    n: usize,
    /// Step 4's calls, and whether the clone's import lock is busy.
    refs: RefCell<Vec<String>>,
    refs_busy: std::cell::Cell<bool>,
    /// Step 4's removal fails; step 4 was called while the store's
    /// exclusive lock was held.
    refs_fail: std::cell::Cell<bool>,
    refs_under_ex: std::cell::Cell<bool>,
    /// What `stop` answers at its n-th call (from 1) in a pass, and does
    /// meanwhile (the large tests use it to act during the hash).
    on_stop: RefCell<Option<StopProbe>>,
    stops: std::cell::Cell<usize>,
    held: RefCell<Option<Guard>>,
    /// The gc calls of (e), the clock of the pass, and what the gc answers
    /// (0: ran, 1: busy, 2: stopped, 3: failed).
    gc: RefCell<Vec<String>>,
    wall: std::cell::Cell<u64>,
    gc_answer: std::cell::Cell<u8>,
}

type StopProbe = Box<dyn Fn(&Env, usize) -> bool>;

impl Env {
    fn new() -> Self {
        let root = crate::test_tmp::tempdir().unwrap();
        let parent = SourceStore::open(&root.path().join("parent")).unwrap();
        let receiver = SourceStore::open(&root.path().join("receiver")).unwrap();
        let env = Env {
            root,
            parent,
            receiver,
            n: 0,
            refs: RefCell::new(Vec::new()),
            refs_busy: std::cell::Cell::new(true),
            refs_fail: std::cell::Cell::new(false),
            refs_under_ex: std::cell::Cell::new(false),
            on_stop: RefCell::new(None),
            stops: std::cell::Cell::new(0),
            held: RefCell::new(None),
            gc: RefCell::new(Vec::new()),
            wall: std::cell::Cell::new(NOW),
            gc_answer: std::cell::Cell::new(0),
        };
        env.sql(
            "UPDATE meta SET value='done' WHERE key IN ('legacy_registration','bytes_fill','clone_ref_fill')",
        );
        // (this process has started its recount, as the caller ensures)
        *env.receiver.retention.recounted.lock().unwrap() = Some(std::time::Instant::now());
        env
    }
    fn sql(&self, s: &str) {
        self.receiver
            .retention
            .connect()
            .unwrap()
            .execute_batch(s)
            .unwrap();
    }
    fn count(&self, s: &str) -> i64 {
        self.receiver
            .retention
            .connect()
            .unwrap()
            .query_row(s, [], |r| r.get(0))
            .unwrap()
    }
    /// A received source made of `files` (name, content), used at `used`.
    fn source(&mut self, files: &[(&str, &str)], used: i64) -> String {
        let m = self.captured(files);
        let token = self.receiver.begin_import().unwrap();
        for e in &m.object_manifest.entries {
            // Model a transfer plan: this fixture has no concurrent collector,
            // so the second source can reuse blobs already at the receiver.
            if self.receiver.has_blob(&e.hash) {
                continue;
            }
            let want = crate::source::diff::BlobWant {
                hash: e.hash.clone(),
                size: e.size,
            };
            let bytes = self.parent.read_blob(&e.hash).unwrap();
            self.receiver
                .ingest_blob_with_token(&token, &want, &mut &bytes[..])
                .unwrap();
        }
        self.receiver.publish_received(&m, None).unwrap();
        // (the receipt's token is released, as the receiving path does)
        self.sql("DELETE FROM member WHERE root LIKE 'import:%'; DELETE FROM root WHERE id LIKE 'import:%'; DELETE FROM import_session;");
        self.sql(&format!(
            "UPDATE root SET used_ms={used} WHERE id='receive:{}'",
            m.source_id
        ));
        m.source_id.clone()
    }
    /// A source captured by the parent and not yet received.
    fn captured(&mut self, files: &[(&str, &str)]) -> CiManifest {
        self.n += 1;
        let dir = self.root.path().join(format!("in-{}", self.n));
        std::fs::create_dir(&dir).unwrap();
        for (name, content) in files {
            std::fs::write(dir.join(name), content).unwrap();
        }
        let m = capture(
            &BTreeMap::new(),
            &self.parent,
            &SourceRequest::Directory { dir },
            &CaptureParams::default(),
        )
        .unwrap()
        .manifest;
        let ci = crate::source::classify::ci_id_of(&m.source_id).unwrap();
        self.parent.manifest(&ci).unwrap().unwrap()
    }
    /// Its blobs, through the receipt `token`.
    fn ingest_with(&self, token: &ImportToken, m: &CiManifest) {
        for e in &m.object_manifest.entries {
            let want = crate::source::diff::BlobWant {
                hash: e.hash.clone(),
                size: e.size,
            };
            let bytes = self.parent.read_blob(&e.hash).unwrap();
            self.receiver
                .ingest_blob_with_token(token, &want, &mut &bytes[..])
                .unwrap();
        }
    }
    fn received(&self, id: &str) -> bool {
        let held = self.receiver.mutation_guard().unwrap();
        self.receiver.received(&held, id).unwrap()
    }
    /// Seed the source clock so that the next pass trusts `NOW`.
    fn trust_clock(&self) {
        let state = crate::results::clock_policy::step(None, Some("b"), NOW - AGE, 0, AGE)
            .state
            .unwrap();
        self.receiver
            .retention
            .connect()
            .unwrap()
            .execute(
                "INSERT INTO meta(key,value) VALUES('received_clock',?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                [serde_json::to_string(&state).unwrap()],
            )
            .unwrap();
    }
    fn pass_with(
        &self,
        cap: u64,
        uses: &dyn Fn(&str, Option<&crate::ids::SourceId>) -> Result<SourceUse>,
    ) -> Result<ReceivedPassReport> {
        self.receiver.received_pass(&ReceivedPassInputs {
            wall: self.wall.get(),
            mono: AGE,
            boot: Some("b".into()),
            max_age_ms: AGE,
            cap_bytes: cap,
            uses,
            stop: &|| {
                let n = self.stops.get() + 1;
                self.stops.set(n);
                self.on_stop.borrow().as_ref().is_some_and(|f| f(self, n))
            },
            refs: &|clone, source, row| {
                // (M2: no git under the store's exclusive lock)
                self.refs_under_ex
                    .set(self.refs_under_ex.get() || self.receiver.retention.guard(false).is_err());
                if self.refs_busy.get() {
                    return Ok(false);
                }
                if !(row.held)()? {
                    if self.refs_fail.get() && clone.starts_with('f') {
                        anyhow::bail!("git failed");
                    }
                    self.refs.borrow_mut().push(format!("{clone}:{source}"));
                }
                (row.done)()?;
                Ok(true)
            },
            gc: &|clone, _| {
                // (no git under the store's exclusive lock either)
                self.refs_under_ex
                    .set(self.refs_under_ex.get() || self.receiver.retention.guard(false).is_err());
                self.gc.borrow_mut().push(clone.to_string());
                match self.gc_answer.get() {
                    0 => Ok(CloneGc::Ran),
                    1 => Ok(CloneGc::Busy),
                    2 => Ok(CloneGc::Stopped),
                    3 => anyhow::bail!("gc failed"),
                    _ => Ok(CloneGc::Refused),
                }
            },
        })
    }
    fn pass(&self) -> ReceivedPassReport {
        self.pass_with(u64::MAX, &|_, _| Ok(SourceUse::Ended(None)))
            .unwrap()
    }
    /// The sizes of the object files the index has a row for.
    fn files_on_disk(&self) -> u64 {
        let c = self.receiver.retention.connect().unwrap();
        let mut s = c.prepare("SELECT path FROM object").unwrap();
        let paths: Vec<String> = s
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        paths
            .iter()
            .filter_map(|p| std::fs::symlink_metadata(self.receiver.root().join(p)).ok())
            .map(|m| m.len())
            .sum()
    }
    fn store_bytes(&self) -> u64 {
        self.receiver.store_bytes().unwrap().unwrap()
    }
}

const OLD: i64 = (NOW - AGE - 1) as i64;
const YOUNG: i64 = (NOW - AGE + 1) as i64;

/// (g)10, (g)13: an unreferenced source unused for longer than the age goes
/// (its manifest, its own blobs and its rows); a younger one stays; a blob
/// another source holds stays; `store_bytes` matches the files.
#[test]
fn an_expired_unreferenced_source_goes_and_a_younger_one_stays() {
    let mut env = Env::new();
    let old = env.source(&[("a", "only old"), ("s", "shared")], OLD);
    let young = env.source(&[("b", "only young"), ("s", "shared")], YOUNG);
    env.trust_clock();
    let report = env.pass();
    assert_eq!(report.detached, 1, "{report:?}");
    assert!(!report.stuck && report.gate.is_none(), "{report:?}");
    assert!(!env.received(&old));
    assert!(env.received(&young));
    assert!(!env
        .receiver
        .root()
        .join(format!("manifests/{old}.json"))
        .exists());
    // every row of the old source is gone, the young one's are all there
    {
        let c = env.receiver.retention.connect().unwrap();
        let mut s = c.prepare("SELECT r.id||'|'||r.kind||'|'||ifnull(m.object,'-') FROM root r LEFT JOIN member m ON m.root=r.id").unwrap();
        let rows: Vec<String> = s
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            env.count("SELECT count(*) FROM root WHERE id LIKE 'drop:%'"),
            0,
            "{rows:#?} {report:?}"
        );
    }
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
    let m = env.receiver.manifest(&young).unwrap().unwrap();
    for e in &m.object_manifest.entries {
        assert!(env.receiver.read_blob(&e.hash).is_ok());
    }
    assert_eq!(env.store_bytes(), env.files_on_disk());
    // a new import is not refused afterwards
    drop(env.receiver.begin_import().unwrap());
}

/// (g)10: while the clock holds, nothing goes by age.
#[test]
fn nothing_goes_by_age_while_the_clock_holds() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old")], OLD);
    let report = env.pass();
    assert!(report.clock_held, "{report:?}");
    assert_eq!(report.detached, 0);
    assert!(env.received(&old));
}

/// (g)2, (g)3, (h)7: a live attempt (of any member) or a pin keeps the
/// source; a failed lookup keeps it too.
#[test]
fn a_referenced_source_stays() {
    let mut env = Env::new();
    let live = env.source(&[("a", "live")], OLD);
    let broken = env.source(&[("b", "broken")], OLD);
    env.trust_clock();
    let report = env
        .pass_with(u64::MAX, &|s, _| {
            if s == live {
                Ok(SourceUse::Live)
            } else if s == broken {
                anyhow::bail!("worker.db is busy")
            } else {
                Ok(SourceUse::Ended(None))
            }
        })
        .unwrap();
    assert_eq!(report.detached, 0, "{report:?}");
    assert!(env.received(&live));
    assert!(env.received(&broken));
}

/// L6: a source whose attempt ended after its recorded time is treated as
/// used at the attempt's terminal time.
#[test]
fn an_attempt_that_ended_later_counts_as_the_last_use() {
    let mut env = Env::new();
    let id = env.source(&[("a", "ended")], OLD);
    env.trust_clock();
    let report = env
        .pass_with(u64::MAX, &|_, _| Ok(SourceUse::Ended(Some(YOUNG))))
        .unwrap();
    assert_eq!(report.detached, 0, "{report:?}");
    assert!(env.received(&id));
    assert_eq!(
        env.count(&format!("SELECT used_ms FROM root WHERE id='receive:{id}'")),
        YOUNG
    );
}

/// (g)4: a source another received source's graph names stays however old,
/// and goes once that parent is gone.
#[test]
fn a_submodule_source_stays_while_its_parent_is_there() {
    let mut env = Env::new();
    let child = env.source(&[("c", "child")], OLD);
    let parent = env.source(&[("p", "parent")], YOUNG);
    env.sql(&format!(
        "INSERT INTO graph(root,source,done) VALUES('receive:{parent}','{child}',1)"
    ));
    env.trust_clock();
    assert_eq!(env.pass().detached, 0);
    assert!(env.received(&child));
    env.sql(&format!("DELETE FROM graph WHERE root='receive:{parent}'"));
    assert_eq!(env.pass().detached, 1);
    assert!(!env.received(&child));
    assert!(env.received(&parent));
}

/// (g)11, (g)13: over the cap, the oldest unreferenced sources go until the
/// total is under it, also while the clock holds; nothing goes by size
/// before every size is known.
#[test]
fn over_the_cap_the_oldest_go_until_it_is_met() {
    let mut env = Env::new();
    let a = env.source(&[("a", &"a".repeat(4000))], 10);
    let b = env.source(&[("b", &"b".repeat(4000))], 20);
    let c = env.source(&[("c", &"c".repeat(4000))], 30);
    let total = env.store_bytes();
    // room for two of the three
    let cap = total - 3000;
    env.sql("UPDATE meta SET value='' WHERE key='bytes_fill'");
    assert_eq!(
        env.pass_with(cap, &|_, _| Ok(SourceUse::Ended(None)))
            .unwrap()
            .detached,
        0
    );
    env.sql("UPDATE meta SET value='done' WHERE key='bytes_fill'");
    let report = env
        .pass_with(cap, &|_, _| Ok(SourceUse::Ended(None)))
        .unwrap();
    assert!(report.clock_held, "{report:?}");
    assert_eq!(report.detached, 1, "{report:?}");
    assert!(!env.received(&a));
    assert!(env.received(&b) && env.received(&c));
    assert!(env.store_bytes() <= cap);
    assert_eq!(env.store_bytes(), env.files_on_disk());
}

/// (g)22: a store with a parent's root is left alone; (g) gate: nothing
/// goes while the legacy registration is pending.
#[test]
fn a_parent_root_or_a_closed_gate_stops_the_pass() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old")], OLD);
    env.trust_clock();
    env.sql("INSERT INTO root(id,kind,source) VALUES('run:x','run',NULL)");
    assert!(env.pass().parent);
    env.sql("DELETE FROM root WHERE id='run:x'");
    env.sql("UPDATE meta SET value='pending' WHERE key='legacy_registration'");
    assert_eq!(env.pass().gate, Some(Gate::LegacyRegistration));
    assert!(env.received(&old));
}

/// (e), step 4: the clone ref a detached source leaves is recorded in a
/// `ref_drop:` row; one another root still has is not.
#[test]
fn a_detach_records_the_clone_refs_it_orphans() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old")], OLD);
    env.sql(&format!(
        "INSERT INTO clone_ref(clone,source,root) VALUES('c1','{old}','receive:{old}'),('c2','{old}','receive:{old}'),('c2','{old}','other')"
    ));
    env.trust_clock();
    assert_eq!(env.pass().detached, 1);
    assert_eq!(
        env.count(&format!(
            "SELECT count(*) FROM meta WHERE key='ref_drop:c1:{old}'"
        )),
        1
    );
    assert_eq!(
        env.count("SELECT count(*) FROM meta WHERE key LIKE 'ref_drop:c2:%'"),
        0
    );
    assert_eq!(
        env.count(&format!(
            "SELECT count(*) FROM clone_ref WHERE root='receive:{old}'"
        )),
        0
    );
}

/// (g)21: a pass killed after a claim leaves it; the next pass finishes it
/// first, and then imports are not refused.
#[test]
fn a_claim_left_by_a_crash_is_finished_by_the_next_pass() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old")], OLD);
    env.trust_clock();
    set_fault(Some("after_claim"));
    let failed = env.pass_with(u64::MAX, &|_, _| Ok(SourceUse::Ended(None)));
    set_fault(None);
    assert!(failed.is_err());
    assert!(env.count("SELECT count(*) FROM source_delete_claim WHERE done=0") > 0);
    assert!(env.receiver.begin_import().is_err());
    let report = env.pass();
    assert!(!report.stuck, "{report:?}");
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
    assert!(!env.received(&old));
    assert_eq!(env.store_bytes(), env.files_on_disk());
    drop(env.receiver.begin_import().unwrap());
}

/// (g)37: a member that cannot be proven does not stop the members after
/// it; the cursor moves past it.
#[test]
fn an_unproven_member_does_not_stop_the_ones_after_it() {
    let mut env = Env::new();
    let a = env.source(&[("a", "first")], OLD);
    let b = env.source(&[("b", "second")], OLD);
    // the first source's blob is changed by hand: it cannot be proven
    let ma = env.receiver.manifest(&a).unwrap().unwrap();
    let hash = ma.object_manifest.entries[0].hash.clone();
    let path: String = env
        .receiver
        .retention
        .connect()
        .unwrap()
        .query_row("SELECT path FROM object WHERE id='b:'||?1", [&hash], |r| {
            r.get(0)
        })
        .unwrap();
    let file = env.receiver.root().join(&path);
    let mut perm = std::fs::metadata(&file).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perm, 0o600);
    std::fs::set_permissions(&file, perm).unwrap();
    std::fs::write(&file, b"changed").unwrap();
    env.trust_clock();
    let report = env.pass();
    assert_eq!(report.detached, 2, "{report:?}");
    assert!(report.kept >= 1, "{report:?}");
    // the changed file stays with its membership; the other source's files went
    assert!(file.exists());
    let mb_left = env.count(&format!(
        "SELECT count(*) FROM member WHERE root LIKE 'drop:{b}:%'"
    ));
    assert_eq!(mb_left, 0);
    assert_eq!(
        env.count(&format!(
            "SELECT count(*) FROM member WHERE root LIKE 'drop:{a}:%'"
        )),
        1
    );
}

/// (g)14 (the section bound): one section checks at most 32 candidates.
#[test]
fn a_section_checks_at_most_32_candidates() {
    let mut env = Env::new();
    for i in 0..33 {
        env.source(&[("f", &format!("source {i}"))], OLD);
    }
    env.trust_clock();
    let asked = RefCell::new(0usize);
    let report = env
        .pass_with(u64::MAX, &|_, _| {
            *asked.borrow_mut() += 1;
            Ok(SourceUse::Live)
        })
        .unwrap();
    assert_eq!(report.detached, 0);
    // every candidate is asked once, over two sections (a third finds no
    // candidate, a fourth only that step 0 has nothing)
    assert_eq!(*asked.borrow(), 33);
    assert_eq!(report.sections, 4, "{report:?}");
}

/// Review M1: nothing is detached while a root waits for its `clone_ref`
/// retry (its time is not known: a missing one would sort it oldest), and
/// nothing by size while a size waits for its retry.
#[test]
fn a_pending_clone_ref_or_bytes_retry_holds_the_rules() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old")], OLD);
    env.sql(&format!(
        "UPDATE root SET used_ms=NULL WHERE id='receive:{old}'; INSERT INTO clone_ref_retry VALUES('receive:{old}',1,0)"
    ));
    env.trust_clock();
    assert_eq!(env.pass().detached, 0);
    assert!(env.received(&old));
    env.sql("DELETE FROM clone_ref_retry; INSERT INTO bytes_retry VALUES('b:x',1,0)");
    env.sql(&format!(
        "UPDATE root SET used_ms={YOUNG} WHERE id='receive:{old}'"
    ));
    let ended = |_: &str, _: Option<&crate::ids::SourceId>| Ok(SourceUse::Ended(None));
    assert_eq!(env.pass_with(0, &ended).unwrap().detached, 0);
    assert!(env.received(&old));
    env.sql("DELETE FROM bytes_retry");
    assert_eq!(env.pass_with(0, &ended).unwrap().detached, 1);
}

/// Review M2: nothing goes by size while a recount runs or waits.
#[test]
fn nothing_goes_by_size_during_a_recount() {
    let mut env = Env::new();
    let a = env.source(&[("a", "a")], YOUNG);
    let ended = |_: &str, _: Option<&crate::ids::SourceId>| Ok(SourceUse::Ended(None));
    for key in ["bytes_recount", "bytes_recount_wait"] {
        env.sql(&format!("INSERT INTO meta VALUES('{key}','')"));
        assert_eq!(env.pass_with(0, &ended).unwrap().detached, 0, "{key}");
        assert!(env.received(&a));
        env.sql(&format!("DELETE FROM meta WHERE key='{key}'"));
    }
    assert_eq!(env.pass_with(0, &ended).unwrap().detached, 1);
}

/// Review M3: a blob shared only with a source detached earlier in the
/// section counts as freed: the cap does not take one source too many.
#[test]
fn a_blob_shared_with_a_detached_source_counts_as_freed() {
    let mut env = Env::new();
    let shared = "s".repeat(20_000);
    let a = env.source(&[("a", &"a".repeat(4000)), ("s", &shared)], 10);
    let b = env.source(&[("b", &"b".repeat(4000)), ("s", &shared)], 20);
    let c = env.source(&[("c", &"c".repeat(4000))], 30);
    let cap = env.store_bytes() - 16_000;
    let report = env
        .pass_with(cap, &|_, _| Ok(SourceUse::Ended(None)))
        .unwrap();
    assert_eq!(report.detached, 2, "{report:?}");
    assert!(!env.received(&a) && !env.received(&b));
    assert!(env.received(&c));
    assert!(env.store_bytes() <= cap);
}

/// Review M4: the clone refs of the children a root carried get their
/// `ref_drop:` rows as well.
#[test]
fn a_detach_records_the_carried_children_clone_refs() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old")], OLD);
    env.sql(&format!(
        "INSERT INTO clone_ref(clone,source,root) VALUES('c1','{old}','receive:{old}'),('c3','child','receive:{old}')"
    ));
    env.trust_clock();
    assert_eq!(env.pass().detached, 1);
    assert_eq!(
        env.count(&format!(
            "SELECT count(*) FROM meta WHERE key IN ('ref_drop:c1:{old}','ref_drop:c3:child')"
        )),
        2
    );
}

/// Review M5: the pass asks with the CI id (the pins) and the converted
/// `SourceId` (`worker.db`): a pinned source and one a live attempt names
/// stay, the third goes.
#[test]
fn the_pins_and_the_attempts_are_asked_with_their_own_ids() {
    let mut env = Env::new();
    let pinned = env.source(&[("a", "pinned")], OLD);
    let attempted = env.source(&[("b", "attempted")], OLD);
    let free = env.source(&[("c", "free")], OLD);
    let pins = crate::worker::pins::SourcePins::default();
    let _pin = pins.pin(&env.receiver, &pinned).unwrap();
    // (worker.db names sources as `src_<ULID>`)
    let live = crate::source::classify::source_id_of_ci(&attempted)
        .unwrap()
        .to_string();
    assert!(live.starts_with("src_"));
    env.trust_clock();
    let report = env
        .pass_with(u64::MAX, &|ci, id| {
            if pins.pinned(ci) || id.is_some_and(|id| id.as_str() == live) {
                Ok(SourceUse::Live)
            } else {
                Ok(SourceUse::Ended(None))
            }
        })
        .unwrap();
    assert_eq!(report.detached, 1, "{report:?}");
    assert!(env.received(&pinned) && env.received(&attempted));
    assert!(!env.received(&free));
}

/// Review L1: an empty abandoned root goes with its graph rows.
#[test]
fn an_empty_root_goes_with_its_graph_rows() {
    let env = Env::new();
    env.sql("INSERT INTO root(id,kind,source) VALUES('drop:x:1','abandoned',NULL); INSERT INTO graph(root,source,done) VALUES('drop:x:1','y',1)");
    let (what, _) = env.receiver.retention.leftovers_with(1 << 20).unwrap();
    assert_eq!(what, "progress");
    assert_eq!(
        env.count("SELECT count(*) FROM root WHERE id='drop:x:1'"),
        0
    );
    assert_eq!(
        env.count("SELECT count(*) FROM graph WHERE root='drop:x:1'"),
        0
    );
}

/// Review L2: the reads of files that cannot be proven count against the
/// section budget, and the section ends once they took half of it.
#[test]
fn unproven_reads_spend_the_section_budget() {
    let mut env = Env::new();
    let mut files = Vec::new();
    for i in 0..3 {
        let content = format!("{i}").repeat(30);
        let id = env.source(&[("f", &content)], YOUNG);
        let hash = env
            .receiver
            .manifest(&id)
            .unwrap()
            .unwrap()
            .object_manifest
            .entries[0]
            .hash
            .clone();
        // the source becomes a `drop:` root holding only its blob, whose
        // size is not counted and whose content changed
        env.sql(&format!(
            "INSERT INTO root(id,kind,source) VALUES('drop:{id}:1','abandoned',NULL);
             DELETE FROM member WHERE root='receive:{id}' AND object<>'b:{hash}';
             UPDATE member SET root='drop:{id}:1' WHERE root='receive:{id}';
             DELETE FROM root WHERE id='receive:{id}';
             DELETE FROM object_bytes WHERE id='b:{hash}'"
        ));
        let path: String = env
            .receiver
            .retention
            .connect()
            .unwrap()
            .query_row("SELECT path FROM object WHERE id='b:'||?1", [&hash], |r| {
                r.get(0)
            })
            .unwrap();
        let file = env.receiver.root().join(&path);
        let mut perm = std::fs::metadata(&file).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perm, 0o600);
        std::fs::set_permissions(&file, perm).unwrap();
        std::fs::write(&file, "x".repeat(30)).unwrap();
        files.push(file);
    }
    // 100 bytes: the first two reads (30 each) reach half of it
    let (what, report) = env.receiver.retention.leftovers_with(100).unwrap();
    assert_eq!(what, "stuck");
    assert_eq!(report.kept, 2, "{report:?}");
    assert!(files.iter().all(|f| f.exists()));
}

/// Review L3: a claim the section cannot verify is not drained inside it;
/// the pass does not stop on it.
#[test]
fn a_claim_larger_than_the_rest_of_the_budget_waits() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old")], OLD);
    env.trust_clock();
    set_fault(Some("after_claim"));
    let failed = env.pass_with(u64::MAX, &|_, _| Ok(SourceUse::Ended(None)));
    set_fault(None);
    assert!(failed.is_err());
    let pending = env.count("SELECT count(*) FROM source_delete_claim WHERE done=0");
    assert!(pending > 0);
    // (a claim the whole section cannot hash is hashed with the lock let
    // go, spec (d) 「claimの再実行」)
    let (what, _) = env.receiver.retention.leftovers_with(1).unwrap();
    assert_eq!(what, "large");
    assert_eq!(
        env.count("SELECT count(*) FROM source_delete_claim WHERE done=0"),
        pending
    );
    let report = env.pass();
    assert!(!report.stuck, "{report:?}");
    assert!(!env.received(&old));
}

/// Review L4: step 0's page and the candidates follow an index: no scan of
/// a whole table and no sort of every received root.
#[test]
fn the_pass_queries_follow_an_index() {
    let env = Env::new();
    let c = env.receiver.retention.connect().unwrap();
    for sql in super::deletion::PLANNED {
        let mut s = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let args: Vec<i64> = vec![0; s.parameter_count()];
        let plan: Vec<String> = s
            .query_map(rusqlite::params_from_iter(args), |r| r.get::<_, String>(3))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        let text = plan.join("\n");
        eprintln!("{text}");
        assert!(!text.contains("TEMP B-TREE"), "{sql}\n{text}");
        assert!(!plan.iter().any(|l| l.starts_with("SCAN")), "{sql}\n{text}");
    }
}

/// Moves source `id`'s blob alone into an abandoned root `root`; `counted`
/// keeps its `object_bytes` row. Returns the blob's path.
fn abandon_blob(env: &Env, id: &str, root: &str, counted: bool) -> std::path::PathBuf {
    let hash = env
        .receiver
        .manifest(id)
        .unwrap()
        .unwrap()
        .object_manifest
        .entries[0]
        .hash
        .clone();
    env.sql(&format!(
        "INSERT INTO root(id,kind,source) VALUES('{root}','abandoned',NULL);
         DELETE FROM member WHERE root='receive:{id}' AND object<>'b:{hash}';
         UPDATE member SET root='{root}' WHERE root='receive:{id}';
         DELETE FROM root WHERE id='receive:{id}'"
    ));
    if !counted {
        env.sql(&format!("DELETE FROM object_bytes WHERE id='b:{hash}'"));
    }
    let path: String = env
        .receiver
        .retention
        .connect()
        .unwrap()
        .query_row("SELECT path FROM object WHERE id='b:'||?1", [&hash], |r| {
            r.get(0)
        })
        .unwrap();
    env.receiver.root().join(path)
}

/// Review round 2 (b), as changed by the large-blob rule: a member whose
/// size is not counted is looked at (`lstat` through its checked
/// ancestors) before it is read, so it is read only when it fits.
#[test]
fn an_unknown_size_is_looked_at_before_it_is_read() {
    let mut env = Env::new();
    let a = env.source(&[("f", &"a".repeat(200))], YOUNG);
    let b = env.source(&[("f", &"b".repeat(100))], YOUNG);
    let c = env.source(&[("f", &"c".repeat(300))], YOUNG);
    let fa = abandon_blob(&env, &a, "drop:a:1", true);
    let fb = abandon_blob(&env, &b, "drop:b:1", true);
    let fc = abandon_blob(&env, &c, "drop:c:1", false);
    // 1,000: the two known files (200, then 100; each read twice) leave
    // 400; the uncounted one is 300, more than half of that: it waits
    let (what, report) = env.receiver.retention.leftovers_with(1000).unwrap();
    assert_eq!(what, "progress");
    assert_eq!(report.unlinked, 2, "{report:?}");
    assert!(!fa.exists() && !fb.exists());
    assert!(fc.exists());
    assert_eq!(
        env.count("SELECT count(*) FROM member WHERE root='drop:c:1'"),
        1
    );
    // the next section takes it
    let (_, report) = env.receiver.retention.leftovers_with(1000).unwrap();
    assert_eq!(report.unlinked, 1, "{report:?}");
    assert!(!fc.exists());
}

/// Review round 2 (a): step 0 pages only roots with members; an empty
/// abandoned `import:` root still goes, with its token's unused session.
#[test]
fn an_empty_import_root_goes_with_its_session() {
    let env = Env::new();
    env.sql(
        "INSERT INTO root(id,kind,source) VALUES('import:t1','abandoned',NULL);
         INSERT INTO import_session(token,state) VALUES('t1','pending')",
    );
    let (what, report) = env.receiver.retention.leftovers_with(1 << 20).unwrap();
    assert_eq!(what, "progress", "{report:?}");
    assert_eq!(
        env.count("SELECT count(*) FROM root WHERE id='import:t1'"),
        0
    );
    assert_eq!(
        env.count("SELECT count(*) FROM import_session WHERE token='t1'"),
        0
    );
}

/// Caller condition L5: nothing is detached before this process started
/// its recount (the rewind of the fills).
#[test]
fn nothing_is_detached_before_the_process_recounts() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old")], OLD);
    env.trust_clock();
    *env.receiver.retention.recounted.lock().unwrap() = None;
    let report = env.pass();
    assert_eq!(report.detached, 0, "{report:?}");
    assert!(env.received(&old));
    // the recount starts (and, the fills done again, ends)
    while !env.receiver.retention.recount_bytes(1000).unwrap() {
        env.sql("UPDATE meta SET value='done' WHERE key IN ('bytes_fill','clone_ref_fill')");
    }
    assert!(env.receiver.retention.recounted.lock().unwrap().is_some());
    env.trust_clock();
    let report = env.pass();
    assert_eq!(report.detached, 1, "{report:?}");
    assert!(!env.received(&old));
}

/// Review round 1 (M1, L1): a pass whose `stop` is true (the agent is
/// stopping, or a version is on trial) runs no section and detaches nothing.
#[test]
fn a_stopped_pass_runs_no_section() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old")], OLD);
    env.trust_clock();
    let report = env
        .receiver
        .received_pass(&ReceivedPassInputs {
            wall: NOW,
            mono: AGE,
            boot: Some("b".into()),
            max_age_ms: AGE,
            cap_bytes: u64::MAX,
            uses: &|_, _| Ok(SourceUse::Ended(None)),
            stop: &|| true,
            refs: &|_, _, _| Ok(true),
            gc: &|_, stop| {
                Ok(if stop() {
                    CloneGc::Stopped
                } else {
                    CloneGc::Ran
                })
            },
        })
        .unwrap();
    assert_eq!(report.sections, 0, "{report:?}");
    assert_eq!(report.detached, 0, "{report:?}");
    assert!(env.received(&old));
    // the same pass, not stopped, detaches it
    assert_eq!(env.pass().detached, 1);
}

/// Review round 1 (L2): a section removes at most 64 empty roots.
#[test]
fn empty_roots_go_a_bounded_number_a_section() {
    let env = Env::new();
    let rows: String = (0..100)
        .map(|i| format!("INSERT INTO root(id,kind,source) VALUES('drop:e:{i}','abandoned',NULL);"))
        .collect();
    env.sql(&rows);
    let (what, _) = env.receiver.retention.leftovers_with(1 << 20).unwrap();
    assert_eq!(what, "progress");
    assert_eq!(
        env.count("SELECT count(*) FROM root WHERE id LIKE 'drop:e:%'"),
        36
    );
    let (_, _) = env.receiver.retention.leftovers_with(1 << 20).unwrap();
    assert_eq!(
        env.count("SELECT count(*) FROM root WHERE id LIKE 'drop:e:%'"),
        0
    );
}

/// A pass whose section budget is `bytes` (64 MiB in production).
fn pass_budget(env: &Env, bytes: u64) -> ReceivedPassReport {
    super::deletion::set_budget(bytes);
    let report = env.pass();
    super::deletion::set_budget(64 * 1024 * 1024);
    report
}

/// (g)14, (g)41: a blob larger than the in-lock proof may read (half a
/// section) is claimed, hashed with the lock let go and unlinked, one per
/// pass; no claim is left between passes.
#[test]
fn a_large_blob_goes_one_per_pass() {
    let mut env = Env::new();
    let a = env.source(&[("f", &"a".repeat(600))], YOUNG);
    let b = env.source(&[("f", &"b".repeat(600))], YOUNG);
    let fa = abandon_blob(&env, &a, "drop:a:1", true);
    let fb = abandon_blob(&env, &b, "drop:b:1", true);
    let report = pass_budget(&env, 1000);
    assert_eq!(report.unlinked, 1, "{report:?}");
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
    assert!(!fa.exists() && fb.exists());
    let report = pass_budget(&env, 1000);
    assert_eq!(report.unlinked, 1, "{report:?}");
    assert!(!fb.exists());
    assert_eq!(
        env.count("SELECT count(*) FROM root WHERE id LIKE 'drop:%'"),
        0
    );
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
    assert_eq!(env.store_bytes(), env.files_on_disk());
}

/// A large blob whose content is not its name withdraws its claim: the
/// file and its membership stay, no claim is left, the root waits for its
/// next try, and `begin_import` is not refused.
#[test]
fn a_large_blob_that_is_not_its_content_stays() {
    let mut env = Env::new();
    let a = env.source(&[("f", &"a".repeat(600))], YOUNG);
    let fa = abandon_blob(&env, &a, "drop:a:1", true);
    let mut perm = std::fs::metadata(&fa).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perm, 0o600);
    std::fs::set_permissions(&fa, perm).unwrap();
    std::fs::write(&fa, "x".repeat(600)).unwrap();
    let report = pass_budget(&env, 1000);
    assert_eq!((report.unlinked, report.kept), (0, 1), "{report:?}");
    assert!(fa.exists());
    assert_eq!(
        env.count("SELECT count(*) FROM member WHERE root='drop:a:1'"),
        1
    );
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
    assert_eq!(
        env.count("SELECT count(*) FROM publication WHERE state='claimed'"),
        0
    );
    assert_eq!(
        env.count("SELECT count(*) FROM drop_retry WHERE root='drop:a:1'"),
        1
    );
    drop(env.receiver.begin_import().unwrap());
}

/// (g)39: a large claim left by a crash is finished by the next pass, and
/// `begin_import` is not refused after it.
#[test]
fn a_large_claim_left_by_a_crash_is_finished_by_the_next_pass() {
    let mut env = Env::new();
    let a = env.source(&[("f", &"a".repeat(600))], YOUNG);
    let fa = abandon_blob(&env, &a, "drop:a:1", true);
    set_fault(Some("after_large_claim"));
    super::deletion::set_budget(1000);
    let failed = env.pass_with(u64::MAX, &|_, _| Ok(SourceUse::Ended(None)));
    set_fault(None);
    assert!(failed.is_err());
    assert_eq!(
        env.count("SELECT count(*) FROM source_delete_claim WHERE done=0"),
        1
    );
    // (the membership stays until the claim completes)
    assert_eq!(
        env.count("SELECT count(*) FROM member WHERE root='drop:a:1'"),
        1
    );
    let report = pass_budget(&env, 1000);
    assert!(!report.stuck, "{report:?}");
    assert_eq!(report.unlinked, 1, "{report:?}");
    assert!(!fa.exists());
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
    assert_eq!(
        env.count("SELECT count(*) FROM member WHERE root='drop:a:1'"),
        0
    );
    drop(env.receiver.begin_import().unwrap());
}

/// Rewrite the one claim as an earlier boot wrote it: every `st_dev` in it
/// is another.
fn forge_devices(env: &Env) {
    let c = env.receiver.retention.connect().unwrap();
    let raw: String = c
        .query_row("SELECT claim_json FROM source_delete_claim", [], |r| {
            r.get(0)
        })
        .unwrap();
    let mut claim: serde_json::Value = serde_json::from_str(&raw).unwrap();
    let bump = |v: &mut serde_json::Value| *v = v.as_u64().unwrap().wrapping_add(1).into();
    bump(&mut claim["store"][0]);
    for parent in claim["parents"].as_array_mut().unwrap() {
        bump(&mut parent[0]);
    }
    bump(&mut claim["leaf"]["dev"]);
    c.execute(
        "UPDATE source_delete_claim SET claim_json=?1",
        [claim.to_string()],
    )
    .unwrap();
}

/// A large claim written before a reboot is hashed and finished after it.
#[test]
fn a_large_claim_of_an_earlier_boot_is_finished() {
    let mut env = Env::new();
    let a = env.source(&[("f", &"a".repeat(600))], YOUNG);
    let fa = abandon_blob(&env, &a, "drop:a:1", true);
    set_fault(Some("after_large_claim"));
    super::deletion::set_budget(1000);
    let failed = env.pass_with(u64::MAX, &|_, _| Ok(SourceUse::Ended(None)));
    set_fault(None);
    assert!(failed.is_err());
    forge_devices(&env);
    let report = pass_budget(&env, 1000);
    assert_eq!(report.unlinked, 1, "{report:?}");
    assert!(!fa.exists());
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
}

/// A claim whose file is gone completes after a reboot too.
#[test]
fn a_gone_claim_of_an_earlier_boot_completes() {
    let (env, _fa, object, _, _) = gone_claim("after_unlink");
    forge_devices(&env);
    let mut c = env.receiver.retention.connect().unwrap();
    assert_eq!(
        env.receiver.retention.complete_gone_claims(&mut c).unwrap(),
        1
    );
    assert_eq!(
        env.count(&format!(
            "SELECT count(*) FROM source_delete_claim WHERE object='{object}'"
        )),
        0
    );
}

/// A root with an unproven member is read again only when its next try is
/// due (spec 25.8 5b, rootごとの次に試す時刻).
#[test]
fn an_unproven_root_waits_for_its_next_try() {
    let mut env = Env::new();
    let a = env.source(&[("f", &"a".repeat(30))], YOUNG);
    let fa = abandon_blob(&env, &a, "drop:a:1", true);
    let mut perm = std::fs::metadata(&fa).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perm, 0o600);
    std::fs::set_permissions(&fa, perm).unwrap();
    std::fs::write(&fa, "x".repeat(30)).unwrap();
    let (what, report) = env.receiver.retention.leftovers_with(1000).unwrap();
    assert_eq!((what, report.kept), ("stuck", 1));
    assert_eq!(
        env.count("SELECT count(*) FROM drop_retry WHERE root='drop:a:1'"),
        1
    );
    // not due: nothing is read
    let (what, report) = env.receiver.retention.leftovers_with(1000).unwrap();
    assert_eq!((what, report.kept), ("none", 0));
    // due: read again
    env.sql("UPDATE drop_retry SET next_ms=0");
    let (what, report) = env.receiver.retention.leftovers_with(1000).unwrap();
    assert_eq!((what, report.kept), ("stuck", 1));
    // the row goes with its root
    env.sql("DELETE FROM member WHERE root='drop:a:1'");
    env.receiver.retention.leftovers_with(1000).unwrap();
    assert_eq!(env.count("SELECT count(*) FROM drop_retry"), 0);
}

/// Spec 25.8 5b: the agent tick's token patrol takes no exclusive lock: a
/// file only an abandoned token holds is left to step 0 of the pass.
#[test]
fn the_tick_leaves_unshared_token_files_to_the_pass() {
    let mut env = Env::new();
    let a = env.source(&[("f", "token")], YOUNG);
    let fa = abandon_blob(&env, &a, "import:01ARZ3NDEKTSV4RRFFQ69G5FAV", true);
    let report = env.receiver.release_abandoned_imports().unwrap();
    assert_eq!(report.unlinked, 0, "{report:?}");
    assert!(fa.exists());
    let report = env.pass();
    assert_eq!(report.unlinked, 1, "{report:?}");
    assert!(!fa.exists());
}

/// (e) step 4, (g)18, (g)29: a `ref_drop:` row removes the refs once the
/// clone's import lock is free; a busy lock keeps the row for a later
/// section; a source received again keeps its refs and only the row goes.
#[test]
fn step_4_removes_orphaned_refs_unless_received_again() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old")], OLD);
    env.sql(&format!(
        "INSERT INTO clone_ref(clone,source,root) VALUES('c1','{old}','receive:{old}');
         INSERT INTO meta(key,value) VALUES('ref_drop:c2:again','');
         INSERT INTO clone_ref(clone,source,root) VALUES('c2','again','receive:again')"
    ));
    env.trust_clock();
    // busy: both rows stay (the check of `clone_ref` is made under the
    // import lock), with a next try
    let report = env.pass();
    assert_eq!(report.detached, 1, "{report:?}");
    let key = format!("SELECT count(*) FROM meta WHERE key='ref_drop:c1:{old}'");
    assert_eq!(env.count(&key), 1);
    let again = "SELECT count(*) FROM meta WHERE key='ref_drop:c2:again'";
    assert_eq!(env.count(again), 1);
    assert_eq!(env.count("SELECT count(*) FROM ref_retry"), 2);
    // free (and its next try come): removed, never under the exclusive lock
    env.refs_busy.set(false);
    env.sql("UPDATE ref_retry SET next_ms=0");
    let report = env.pass();
    assert!(!env.refs_under_ex.get());
    assert_eq!(report.refs, 2, "{report:?}");
    assert_eq!(env.count(&key), 0);
    assert_eq!(env.count(again), 0);
    assert_eq!(*env.refs.borrow(), vec![format!("c1:{old}")]);
    assert_eq!(env.count("SELECT count(*) FROM ref_retry"), 0);
}

/// Review round 1 (L2): rows whose removal failed wait for their next try,
/// so the rows after them are reached in the same pass.
#[test]
fn failing_ref_rows_do_not_starve_the_rest() {
    let env = Env::new();
    // 32 rows whose removal fails (clones `f..`), then 8 that work
    let rows: String = (0..40)
        .map(|i| format!("('ref_drop:{}{i:02}:s','')", if i < 32 { "f" } else { "g" }))
        .collect::<Vec<_>>()
        .join(",");
    env.sql(&format!("INSERT INTO meta(key,value) VALUES{rows}"));
    env.refs_busy.set(false);
    env.refs_fail.set(true);
    let report = env.pass();
    assert_eq!(report.refs, 8, "{report:?}");
    assert_eq!(
        env.count("SELECT count(*) FROM meta WHERE key>='ref_drop:g' AND key<'ref_drop;'"),
        0
    );
    assert_eq!(env.count("SELECT count(*) FROM ref_retry"), 32);
    // the failed ones are not tried again before their time
    env.refs_fail.set(false);
    assert_eq!(env.pass().refs, 0);
}

/// Review round 1 (M2): step 4 waits for the `clone_ref` fill, which writes
/// rows without the import lock.
#[test]
fn step_4_waits_for_the_clone_ref_fill() {
    let env = Env::new();
    env.sql(
        "INSERT INTO meta(key,value) VALUES('ref_drop:c1:s','');
         UPDATE meta SET value='' WHERE key='clone_ref_fill'",
    );
    env.refs_busy.set(false);
    assert_eq!(env.pass().refs, 0);
    env.sql("UPDATE meta SET value='done' WHERE key='clone_ref_fill'");
    assert_eq!(env.pass().refs, 1);
}

/// Review round 1 (L3): `doctor` counts the large undone claims of the
/// older shape (no root), and no other claim.
#[test]
fn doctor_counts_large_old_claims() {
    let dir = crate::test_tmp::tempdir().unwrap();
    let store = SourceStore::open(dir.path()).unwrap();
    let c = store.retention.connect().unwrap();
    c.execute_batch(
        r#"INSERT INTO source_delete_claim(object,incarnation,claim_json,done) VALUES
           ('b:1',1,'{"leaf":{"size":100000000}}',0),
           ('b:2',1,'{"leaf":{"size":100000000},"root":"drop:x"}',0),
           ('b:3',1,'{"leaf":{"size":10}}',0)"#,
    )
    .unwrap();
    assert_eq!(
        crate::source::retention::large_old_claims_read_only(dir.path()).unwrap(),
        Some(1)
    );
}

/// A pass of budget 1,000 over one abandoned 600-byte blob (large), with
/// `probe` as its `stop`: the calls are 1 at the section's start, 2 and 3
/// before each read of the hash, 4 after the lock is taken again.
fn large_pass(probe: StopProbe) -> (Env, std::path::PathBuf, ReceivedPassReport) {
    let mut env = Env::new();
    let a = env.source(&[("f", &"a".repeat(600))], YOUNG);
    let fa = abandon_blob(&env, &a, "drop:a:1", true);
    *env.on_stop.borrow_mut() = Some(probe);
    let report = pass_budget(&env, 1000);
    *env.on_stop.borrow_mut() = None;
    *env.held.borrow_mut() = None;
    (env, fa, report)
}

/// The claim was withdrawn: no claim, the publication live again, the file
/// and its membership kept, the root waiting for its next try.
fn assert_withdrawn(env: &Env, file: &std::path::Path) {
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
    assert_eq!(
        env.count("SELECT count(*) FROM publication WHERE state='claimed'"),
        0
    );
    assert!(file.exists());
    assert_eq!(
        env.count("SELECT count(*) FROM member WHERE root='drop:a:1'"),
        1
    );
    assert_eq!(
        env.count("SELECT count(*) FROM drop_retry WHERE root='drop:a:1'"),
        1
    );
}

/// Review round 1 (M1): the gate closes while the large file is hashed:
/// under the lock taken again the claim is withdrawn.
#[test]
fn a_large_claim_is_withdrawn_when_the_gate_closes_during_the_hash() {
    let (env, fa, report) = large_pass(Box::new(|env, n| {
        if n == 2 {
            env.sql("UPDATE meta SET value='pending' WHERE key='legacy_registration'");
        }
        false
    }));
    assert!(report.gate.is_some(), "{report:?}");
    assert_withdrawn(&env, &fa);
}

/// Review round 1 (M1): the lock cannot be taken again (a shared holder):
/// the claim is withdrawn under the shared lock.
#[test]
fn a_large_claim_is_withdrawn_when_the_retake_is_busy() {
    let (env, fa, report) = large_pass(Box::new(|env, n| {
        if n == 2 {
            *env.held.borrow_mut() = Some(env.receiver.retention.guard(false).unwrap());
        }
        false
    }));
    assert!(report.busy, "{report:?}");
    assert_withdrawn(&env, &fa);
}

/// Review round 1 (M1): with the exclusive lock held elsewhere (no lock to
/// be had), the claim stays for the next pass, which finishes it.
#[test]
fn a_large_claim_stays_only_while_no_lock_can_be_had() {
    let (env, fa, report) = large_pass(Box::new(|env, n| {
        if n == 2 {
            *env.held.borrow_mut() = Some(env.receiver.retention.guard(true).unwrap());
        }
        false
    }));
    assert!(report.busy, "{report:?}");
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 1);
    let report = pass_budget(&env, 1000);
    assert_eq!(report.unlinked, 1, "{report:?}");
    assert!(!fa.exists());
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
}

/// Review round 1 (M1): the agent stops after the hash: the claim is
/// withdrawn under the lock taken again.
#[test]
fn a_large_claim_is_withdrawn_when_the_pass_stops_after_the_hash() {
    let (env, fa, report) = large_pass(Box::new(|_, n| n >= 4));
    assert_eq!(report.unlinked, 0, "{report:?}");
    assert_withdrawn(&env, &fa);
}

/// Review round 1 (L5): the agent stops during the hash: the hash ends
/// there and the claim is withdrawn.
#[test]
fn a_large_claim_is_withdrawn_when_the_pass_stops_during_the_hash() {
    let (env, fa, report) = large_pass(Box::new(|_, n| n >= 2));
    assert_eq!(report.unlinked, 0, "{report:?}");
    assert!(
        env.stops.get() <= 3,
        "the hash read on: {}",
        env.stops.get()
    );
    assert_withdrawn(&env, &fa);
}

/// Review round 1 (M1): the file changes between the hash and the retake
/// (the same content length, so only its identity shows it): nothing is
/// unlinked, the file stays and the claim is withdrawn.
#[test]
fn a_large_claim_is_withdrawn_when_the_file_changes_after_the_hash() {
    let (env, fa, report) = large_pass(Box::new(|env, n| {
        if n == 4 {
            let c = env.receiver.retention.connect().unwrap();
            let path: String = c
                .query_row(
                    "SELECT o.path FROM member m JOIN object o ON o.id=m.object WHERE m.root='drop:a:1'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            let file = env.receiver.root().join(path);
            let mut perm = std::fs::metadata(&file).unwrap().permissions();
            std::os::unix::fs::PermissionsExt::set_mode(&mut perm, 0o600);
            std::fs::set_permissions(&file, perm).unwrap();
            std::fs::write(&file, "x".repeat(600)).unwrap();
        }
        false
    }));
    assert_eq!((report.unlinked, report.stuck), (0, false), "{report:?}");
    assert_withdrawn(&env, &fa);
}

/// Review round 1 (L4): a large claim whose root is no longer abandoned
/// (a crash left it, then the root changed) is not drained but withdrawn.
#[test]
fn a_large_claim_of_a_root_no_longer_abandoned_is_withdrawn() {
    let (env, fa, report) = large_pass(Box::new(|env, n| {
        if n == 4 {
            env.sql("UPDATE root SET kind='receipt' WHERE id='drop:a:1'");
        }
        false
    }));
    assert_eq!((report.unlinked, report.stuck), (0, false), "{report:?}");
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
    assert!(fa.exists());
}

/// Review round 2 (M-a): the large claim is kept (its file gone, its
/// publication still claimed) and a pass with no trigger then finishes it:
/// no claim, no membership, the bytes as on disk.
fn assert_kept_then_finished(env: &Env, file: &std::path::Path) {
    assert!(!file.exists());
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 1);
    assert_eq!(
        env.count("SELECT count(*) FROM publication WHERE state='claimed'"),
        1
    );
    let report = pass_budget(env, 1000);
    assert_eq!(report.unlinked, 1, "{report:?}");
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
    assert_eq!(
        env.count("SELECT count(*) FROM member WHERE root='drop:a:1'"),
        0
    );
    assert_eq!(env.store_bytes(), env.files_on_disk());
}

/// A large claim of `drop:a:1` left with its file gone: the drain failed
/// at `stage`, after the unlink. Returns the env, the file, the object
/// and the source the blob came from.
fn gone_claim(stage: &'static str) -> (Env, std::path::PathBuf, String, String, Vec<String>) {
    let mut env = Env::new();
    let a = env.source(&[("f", &"a".repeat(600))], YOUNG);
    // (two more sources, made before the claim fences the store)
    let more = vec![
        env.source(&[("o", "other")], YOUNG),
        env.source(&[("p", "parent")], YOUNG),
    ];
    let fa = abandon_blob(&env, &a, "drop:a:1", true);
    let object: String = env
        .receiver
        .retention
        .connect()
        .unwrap()
        .query_row("SELECT object FROM member WHERE root='drop:a:1'", [], |r| {
            r.get(0)
        })
        .unwrap();
    set_fault(Some(stage));
    super::deletion::set_budget(1000);
    let _ = env.pass_with(u64::MAX, &|_, _| Ok(SourceUse::Ended(None)));
    set_fault(None);
    super::deletion::set_budget(64 * 1024 * 1024);
    assert!(!fa.exists(), "{stage}");
    assert_eq!(
        env.count("SELECT count(*) FROM source_delete_claim"),
        1,
        "{stage}"
    );
    (env, fa, object, a, more)
}

/// The gone claim completed while its protection stays: no claim, no
/// row of the object, the SDK available again, the bytes as on disk.
fn assert_gone_completed(env: &Env, object: &str, why: &str) {
    assert_eq!(
        env.count("SELECT count(*) FROM source_delete_claim"),
        0,
        "{why}"
    );
    for table in ["object", "member", "object_bytes"] {
        let column = if table == "member" { "object" } else { "id" };
        assert_eq!(
            env.count(&format!(
                "SELECT count(*) FROM {table} WHERE {column}='{object}'"
            )),
            0,
            "{why}: {table}"
        );
    }
    let held = env.receiver.mutation_guard().unwrap();
    held.ensure_sdk_available().expect(why);
    assert_eq!(env.store_bytes(), env.files_on_disk(), "{why}");
}

/// Review round 3 (H-1): a drain that failed after the unlink leaves the
/// claim with its file gone; the next pass completes it although the gate
/// is closed (a pending root) or its root is protected again (it is no
/// longer `abandoned`): the bytes are lost, so the claim protects nothing.
#[test]
fn a_large_claim_whose_file_is_gone_completes_while_protected() {
    for stage in ["after_unlink", "after_fsync", "before_completion"] {
        for trigger in ["gate", "protected"] {
            let (env, _fa, object, _, _) = gone_claim(stage);
            if trigger == "protected" {
                env.sql("UPDATE root SET kind='receipt' WHERE id='drop:a:1'");
            } else {
                env.sql("INSERT INTO root(id,kind) VALUES('import:x','pending')");
            }
            let report = pass_budget(&env, 1000);
            assert_eq!(report.unlinked, 1, "{stage} {trigger} {report:?}");
            assert_gone_completed(&env, &object, &format!("{stage} {trigger}"));
        }
    }
}

/// Review round 3 (H-1): for each kind of protection, a claim whose file is
/// gone completes while the protection stays, the SDK is available again,
/// and the protector fetches the source again: a `received` holder (and a
/// parent that carries it) is no longer in the store (its next attempt is
/// refused with `INPUT_MISSING`), and a publication of a manifest naming
/// the blob answers `InputGone` (`INPUT_MISSING`) instead of a source with
/// a hole.
#[test]
fn a_gone_claim_completes_under_every_protection_and_its_holders_fetch_again() {
    for kind in ["member", "pending", "graph", "own"] {
        let (env, _fa, object, a, more) = gone_claim("after_unlink");
        let (other, parent) = (more[0].clone(), more[1].clone());
        match kind {
            "member" => {
                env.sql(&format!(
                    "INSERT INTO member(root,object) VALUES('receive:{other}','{object}');
                     INSERT INTO graph(root,source,done) VALUES('receive:{parent}','{other}',1)"
                ));
            }
            "pending" => env.sql("INSERT INTO root(id,kind) VALUES('import:x','pending')"),
            "graph" => env.sql(&format!(
                "INSERT INTO graph(root,source,done) VALUES('receive:{parent}','zz',0)"
            )),
            _ => env.sql("UPDATE root SET kind='receipt' WHERE id='drop:a:1'"),
        }
        let report = pass_budget(&env, 1000);
        // (the detached holders' own files may go in the same pass)
        assert!(report.unlinked >= 1, "{kind} {report:?}");
        assert_gone_completed(&env, &object, kind);
        if kind == "member" {
            assert!(!env.received(&other), "the holder fetches again");
            assert!(!env.received(&parent), "its carrier fetches again");
        } else {
            assert!(env.received(&other) && env.received(&parent), "{kind}");
        }
        // (the source of the blob, published again, finds it missing)
        let m = env.parent.manifest(&a).unwrap().unwrap();
        let e = env.receiver.publish_received(&m, None).unwrap_err();
        assert!(
            crate::source::store::input_gone(&e).is_some(),
            "{kind}: {e:#}"
        );
    }
}

/// Review round 4 (L-A): 40 undone claims whose files are there sort before
/// a gone one; the first call reads 32 of them and completes nothing, the
/// next goes on after its cursor and completes the gone one, and a short
/// page leaves no cursor behind.
#[test]
fn present_claims_ahead_do_not_starve_a_gone_one() {
    let (env, _fa, object, _, _) = gone_claim("after_unlink");
    let mut c = env.receiver.retention.connect().unwrap();
    let (raw, path): (String, String) = c
        .query_row(
            "SELECT c.claim_json, (SELECT path FROM object WHERE id LIKE 'b:%' AND id<>?1 LIMIT 1)
             FROM source_delete_claim c",
            [&object],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert!(env.receiver.root().join(&path).is_file());
    let present: String = c
        .query_row("SELECT id FROM object WHERE path=?1", [&path], |r| r.get(0))
        .unwrap();
    let mut claim: serde_json::Value = serde_json::from_str(&raw).unwrap();
    claim["object"] = present.into();
    claim["path"] = path.into();
    for i in 0..40 {
        c.execute(
            "INSERT INTO source_delete_claim(object,incarnation,claim_json,done) VALUES(?1,1,?2,0)",
            params![format!("a{i:02}"), claim.to_string()],
        )
        .unwrap();
    }
    assert_eq!(
        env.receiver.retention.complete_gone_claims(&mut c).unwrap(),
        0
    );
    assert_eq!(
        env.receiver.retention.complete_gone_claims(&mut c).unwrap(),
        1
    );
    assert_eq!(
        env.count(&format!(
            "SELECT count(*) FROM source_delete_claim WHERE object='{object}'"
        )),
        0
    );
    assert_eq!(
        env.count("SELECT count(*) FROM meta WHERE key='gone_claim_cursor'"),
        0
    );
}

/// Review round 4 (L-C): a claim whose leaf cannot be shown gone never
/// completes: its directory unreadable (EACCES), an ancestor replaced by
/// another directory of the same name, or a symlink at the leaf's name.
#[test]
fn a_claim_whose_leaf_is_not_shown_gone_is_not_completed() {
    use std::os::unix::fs::PermissionsExt;
    for case in ["eacces", "replaced", "symlink"] {
        let (env, fa, _object, _, _) = gone_claim("after_unlink");
        let parent = fa.parent().unwrap().to_path_buf();
        match case {
            "eacces" => {
                std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o000)).unwrap();
            }
            "replaced" => {
                std::fs::rename(&parent, parent.with_extension("old")).unwrap();
                std::fs::create_dir(&parent).unwrap();
            }
            _ => std::os::unix::fs::symlink("/nonexistent", &fa).unwrap(),
        }
        let mut c = env.receiver.retention.connect().unwrap();
        let done = env.receiver.retention.complete_gone_claims(&mut c).unwrap();
        if case == "eacces" {
            std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        assert_eq!(done, 0, "{case}");
        assert_eq!(
            env.count("SELECT count(*) FROM source_delete_claim"),
            1,
            "{case}"
        );
    }
}

/// Review round 2 (M-a): the file goes while it is hashed (as after an
/// unlink), and the retake is busy or the gate closes: the claim is not
/// withdrawn, and a later pass finishes it.
#[test]
fn a_large_claim_whose_file_went_during_the_hash_is_not_withdrawn() {
    for trigger in ["busy", "gate"] {
        let (env, fa, report) = large_pass(Box::new(move |env, n| {
            if n == 2 {
                let c = env.receiver.retention.connect().unwrap();
                let path: String = c
                    .query_row(
                        "SELECT o.path FROM member m JOIN object o ON o.id=m.object WHERE m.root='drop:a:1'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                std::fs::remove_file(env.receiver.root().join(path)).unwrap();
                if trigger == "busy" {
                    *env.held.borrow_mut() = Some(env.receiver.retention.guard(false).unwrap());
                } else {
                    env.sql("UPDATE meta SET value='pending' WHERE key='legacy_registration'");
                }
            }
            false
        }));
        assert_eq!(report.unlinked, 0, "{trigger} {report:?}");
        assert!(report.busy || report.gate.is_some(), "{trigger} {report:?}");
        env.sql("UPDATE meta SET value='done' WHERE key='legacy_registration'");
        assert_kept_then_finished(&env, &fa);
    }
}

/// Review round 2 (L-d, L5): a file of three hash chunks, the pass told to
/// stop after the first chunk is read: the hash reads no further (the
/// calls are 1 at the start, 2 and 3 before the first two reads, 4 after
/// the retake), and the claim is withdrawn.
#[test]
fn a_large_hash_stops_between_its_chunks() {
    let mut env = Env::new();
    let big = "a".repeat(3 << 20);
    let a = env.source(&[("f", &big)], YOUNG);
    let fa = abandon_blob(&env, &a, "drop:a:1", true);
    *env.on_stop.borrow_mut() = Some(Box::new(|_, n| n >= 3));
    let report = pass_budget(&env, 4 << 20);
    *env.on_stop.borrow_mut() = None;
    assert_eq!(report.unlinked, 0, "{report:?}");
    assert_eq!(env.stops.get(), 4, "the hash read on");
    assert_withdrawn(&env, &fa);
}

/// Spec (e): a ref removal writes the clone's `gc:` row (last gc, deadline
/// 15 days on); the gc runs at most once a day per clone, one clone a pass,
/// with no source lock held; a busy lock or a stop tries again at the next
/// pass, a failure waits a day; the row goes after its deadline; a source
/// received again (its refs stay) writes no row.
#[test]
fn the_clone_gc_runs_once_a_day_until_its_deadline() {
    const DAY: u64 = 86_400_000;
    let env = Env::new();
    env.refs_busy.set(false);
    env.sql(
        "INSERT INTO meta(key,value) VALUES('ref_drop:r-1:s1',''),('ref_drop:r-2:s2',''),('ref_drop:r-3:s3','');
         INSERT INTO clone_ref(clone,source,root) VALUES('r-3','s3','receive:s3')",
    );
    let row = |c: &str| -> Option<String> {
        env.receiver
            .retention
            .connect()
            .unwrap()
            .query_row(
                "SELECT value FROM meta WHERE key=?1",
                [format!("gc:{c}")],
                |r| r.get(0),
            )
            .optional()
            .unwrap()
    };
    let report = env.pass();
    assert_eq!(report.refs, 3);
    let deadline = NOW + 15 * DAY;
    // (r-3 kept its refs: no gc row)
    assert_eq!(row("r-3"), None);
    // one gc in the pass, the first by key (both never ran)
    assert_eq!(*env.gc.borrow(), ["r-1"]);
    assert_eq!(report.gc, 1);
    assert!(!env.refs_under_ex.get());
    assert_eq!(row("r-1").unwrap(), format!("{NOW}\n{deadline}"));
    assert_eq!(row("r-2").unwrap(), format!("0\n{deadline}"));
    // busy: r-2 waits 10 minutes (review round 1, L5), then is asked again
    env.gc_answer.set(1);
    env.pass();
    env.pass();
    assert_eq!(*env.gc.borrow(), ["r-1", "r-2"]);
    let later = NOW + 600_000;
    assert_eq!(row("r-2").unwrap(), format!("0\n{deadline}\n0\n{later}"));
    env.wall.set(later);
    env.pass();
    assert_eq!(*env.gc.borrow(), ["r-1", "r-2", "r-2"]);
    // stopped: unchanged, asked again at the next pass
    env.gc_answer.set(2);
    let next = later + 600_000;
    env.wall.set(next);
    env.pass();
    env.pass();
    assert_eq!(env.gc.borrow().len(), 5);
    assert_eq!(row("r-2").unwrap(), format!("0\n{deadline}\n0\n{next}"));
    // a failure counts as a run: a day later; it is counted (L6)
    env.gc_answer.set(3);
    env.pass();
    assert_eq!(row("r-2").unwrap(), format!("{next}\n{deadline}\n1\n0"));
    let calls = env.gc.borrow().len();
    env.pass();
    assert_eq!(env.gc.borrow().len(), calls, "once a day per clone");
    // a day later, one each; a run clears the failures
    env.gc_answer.set(0);
    env.wall.set(next + DAY);
    env.pass();
    env.pass();
    env.pass();
    assert_eq!(env.gc.borrow()[calls..], ["r-1", "r-2"]);
    assert_eq!(row("r-2").unwrap(), format!("{}\n{deadline}", next + DAY));
    // past the deadline both rows go, and no gc runs
    env.wall.set(deadline);
    env.pass();
    assert_eq!((row("r-1"), row("r-2")), (None, None));
    assert_eq!(env.gc.borrow().len(), calls + 2);
}

/// Review round 1, L5: a clone whose import lock stays busy does not stay
/// at the head: the next pass gives the other clone its turn.
#[test]
fn a_busy_clone_lets_the_others_have_their_gc() {
    let env = Env::new();
    env.gc_answer.set(1);
    let deadline = NOW + 86_400_000;
    env.sql(&format!(
        "INSERT INTO meta(key,value) VALUES('gc:r-1','0\n{deadline}'),('gc:r-2','0\n{deadline}')"
    ));
    env.pass();
    env.gc_answer.set(0);
    env.pass();
    assert_eq!(*env.gc.borrow(), ["r-1", "r-2"]);
}

/// Review round 1, L6: a gc that fails, or that `extensions.preciousObjects`
/// keeps from running, is said in the report and counted in its row (up
/// to a bound); `doctor` counts the clones that failed 3 times in a row.
#[test]
fn a_failing_clone_gc_is_reported_and_counted() {
    const DAY: u64 = 86_400_000;
    let env = Env::new();
    let deadline = NOW + 10 * DAY;
    env.sql(&format!(
        "INSERT INTO meta(key,value) VALUES('gc:r-1','0\n{deadline}'),('gc:r-2','0\n{deadline}\n{}\n0')",
        GC_FAILS_MAX
    ));
    let state = env.root.path().join("receiver");
    let failing = || crate::source::retention::inspect_gc_failing(&state).unwrap();
    assert_eq!(failing(), 1);
    env.gc_answer.set(3);
    let report = env.pass();
    let f = report.gc_failed.unwrap();
    assert_eq!((f.clone.as_str(), f.failures), ("r-1", 1));
    assert!(f.message.contains("gc failed"), "{}", f.message);
    env.gc_answer.set(4);
    let report = env.pass();
    let f = report.gc_failed.unwrap();
    assert_eq!((f.clone.as_str(), f.failures), ("r-2", GC_FAILS_MAX));
    assert!(f.message.contains("preciousObjects"), "{}", f.message);
    for day in 1..3 {
        env.wall.set(NOW + day * DAY);
        env.pass();
        env.pass();
    }
    assert_eq!(failing(), 2);
    env.gc_answer.set(0);
    env.wall.set(NOW + 3 * DAY);
    assert_eq!(env.pass().gc_failed, None);
    assert_eq!(failing(), 1);
}

/// Review round 1, L1: a deadline a little more than 15 days ahead (the
/// clock stepped back) is brought to 15 days from now; the row stays.
#[test]
fn a_clock_step_back_keeps_the_gc_row() {
    const DAY: u64 = 86_400_000;
    let env = Env::new();
    env.gc_answer.set(1);
    env.sql(&format!(
        "INSERT INTO meta(key,value) VALUES('gc:r-1','{NOW}\n{}')",
        NOW + 15 * DAY + 1
    ));
    env.pass();
    let value: String = env
        .receiver
        .retention
        .connect()
        .unwrap()
        .query_row("SELECT value FROM meta WHERE key='gc:r-1'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(value, format!("{NOW}\n{}", NOW + 15 * DAY));
}

/// Spec (e): a later ref removal moves the deadline and keeps the last gc;
/// a row that is not in the form goes, one whose deadline is more than 15
/// days ahead (the clock went back) stays, brought to 15 days.
#[test]
fn a_later_ref_removal_moves_the_gc_deadline() {
    const DAY: u64 = 86_400_000;
    let env = Env::new();
    env.refs_busy.set(false);
    env.gc_answer.set(1);
    env.sql(&format!(
        "INSERT INTO meta(key,value) VALUES('gc:r-1','{}\n{}'),('gc:r-2','x'),('gc:r-3','0\n{}'),('ref_drop:r-1:s1','')",
        NOW - 1,
        NOW + DAY,
        NOW + 16 * DAY
    ));
    env.pass();
    let value: String = env
        .receiver
        .retention
        .connect()
        .unwrap()
        .query_row("SELECT value FROM meta WHERE key='gc:r-1'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(value, format!("{}\n{}", NOW - 1, NOW + 15 * DAY));
    assert_eq!(
        env.count("SELECT COUNT(*) FROM meta WHERE key LIKE 'gc:%'"),
        2
    );
}

/// Review round 1, L3: an abandoned `receive:<id>` root (a legacy manifest
/// abandoned as invalid after an attempt was accepted on its file while
/// the gate was shut) keeps its files while `<id>` is in use, pinned, or
/// the answer is an error; once nothing uses it, step 0 releases it.
#[test]
fn an_abandoned_received_root_in_use_keeps_its_files() {
    let mut env = Env::new();
    let id = env.source(&[("a", "accepted on a legacy file")], OLD);
    let hash = env
        .receiver
        .manifest(&id)
        .unwrap()
        .unwrap()
        .object_manifest
        .entries[0]
        .hash
        .clone();
    let members = env.count(&format!(
        "SELECT count(*) FROM member WHERE root='receive:{id}'"
    ));
    env.sql(&format!(
        "UPDATE root SET kind='abandoned',source=NULL WHERE id='receive:{id}';
         DELETE FROM graph WHERE root='receive:{id}'"
    ));
    let asked = RefCell::new(Vec::new());
    for answer in [0u8, 1] {
        env.sql("DELETE FROM drop_retry; DELETE FROM meta WHERE key LIKE 'drop_cursor%'");
        let report = env
            .pass_with(u64::MAX, &|s, sid| {
                asked.borrow_mut().push((s.to_string(), sid.is_some()));
                if answer == 0 {
                    Ok(SourceUse::Live)
                } else {
                    anyhow::bail!("worker.db is busy")
                }
            })
            .unwrap();
        assert!(env.receiver.has_blob(&hash), "answer {answer}: {report:?}");
        assert_eq!(
            env.count(&format!(
                "SELECT count(*) FROM member WHERE root='receive:{id}'"
            )),
            members,
            "answer {answer}"
        );
    }
    assert!(asked.borrow().iter().any(|(s, sid)| *s == id && *sid));
    // nobody uses it: it goes at its next try
    env.sql("DELETE FROM drop_retry");
    for _ in 0..3 {
        env.pass();
    }
    assert!(!env.receiver.has_blob(&hash));
    assert_eq!(
        env.count(&format!(
            "SELECT count(*) FROM root WHERE id='receive:{id}'"
        )),
        0
    );
}

/// (g)16, review round 1 L1(a): a receipt in progress (its `receipt` root
/// holds the blobs it took, before `complete()` publishes them) keeps them
/// through a pass that detaches an old source; afterwards the receipt is
/// published, and `begin_import` is not refused.
#[test]
fn a_receipt_in_progress_keeps_its_blobs_through_a_pass() {
    let mut env = Env::new();
    let old = env.source(&[("a", "old and unused")], OLD);
    let coming = env.captured(&[("b", "on its way"), ("c", "also on its way")]);
    let token = env.receiver.begin_import().unwrap();
    env.ingest_with(&token, &coming);
    env.trust_clock();
    let report = env.pass();
    assert_eq!(report.detached, 1, "{report:?}");
    assert!(!env.received(&old));
    assert!(coming
        .object_manifest
        .entries
        .iter()
        .all(|e| env.receiver.has_blob(&e.hash)));
    env.receiver
        .publish_received_with_token(&token, &coming, None)
        .unwrap();
    assert!(env.receiver.manifest(&coming.source_id).unwrap().is_some());
    drop(env.receiver.begin_import().unwrap());
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
}

/// (g)26, review round 1 L1(c): a released token whose members' files
/// were never written (a hash mismatch left only the rows) is finished in
/// one pass: the rows go, and `store_bytes` does not grow.
#[test]
fn a_token_left_with_rows_only_is_finished_in_one_pass() {
    let env = Env::new();
    let token = env.receiver.begin_import().unwrap();
    for i in 0..40u32 {
        let hash = format!("{:064x}", 0xabc0_0000u64 + u64::from(i));
        env.receiver.retention.import_blob(&token, &hash).unwrap();
    }
    let id = SourceStore::import_token_id(&token).to_string();
    // (released as a crash leaves it: abandoned, its absent members not
    // yet forgotten)
    env.sql(&format!(
        "UPDATE root SET kind='abandoned' WHERE id='import:{id}'"
    ));
    let before = env.store_bytes();
    assert_eq!(
        env.count(&format!(
            "SELECT count(*) FROM member WHERE root='import:{id}'"
        )),
        40
    );
    let report = env.pass();
    assert_eq!(
        env.count(&format!(
            "SELECT count(*) FROM member WHERE root='import:{id}'"
        )),
        0,
        "{report:?}"
    );
    assert_eq!(
        env.count(&format!("SELECT count(*) FROM root WHERE id='import:{id}'")),
        0
    );
    assert_eq!(
        env.count("SELECT count(*) FROM object WHERE id LIKE 'b:%abc%'"),
        0
    );
    assert!(env.store_bytes() <= before);
    assert_eq!(env.store_bytes(), env.files_on_disk());
}

/// (g)27, review round 1: sources a parent names are not candidates (the
/// candidate SQL leaves them out), so 33 of them do not use up a section's
/// 32 slots: the old source nobody names is the only one asked, and goes.
#[test]
fn named_children_do_not_use_up_the_candidate_slots() {
    let mut env = Env::new();
    let parent = env.source(&[("p", "the parent")], YOUNG);
    let mut children = Vec::new();
    for i in 0..33 {
        children.push(env.source(&[("c", &format!("child {i}"))], OLD - 1));
    }
    for child in &children {
        env.sql(&format!(
            "INSERT INTO graph(root,source,done) VALUES('receive:{parent}','{child}',1)"
        ));
    }
    let lone = env.source(&[("l", "nobody names it")], OLD);
    env.trust_clock();
    let asked = RefCell::new(Vec::new());
    let report = env
        .pass_with(u64::MAX, &|s, _| {
            asked.borrow_mut().push(s.to_string());
            Ok(SourceUse::Ended(None))
        })
        .unwrap();
    assert_eq!(report.detached, 1, "{report:?}");
    assert_eq!(*asked.borrow(), vec![lone.clone()]);
    assert!(!env.received(&lone));
    assert!(children.iter().all(|c| env.received(c)));
}

/// (g)30, review round 1: with a small section budget, a source of more
/// than 1,000 members shared with another root is detached a page of 1,000
/// rows a section, and a blob larger than half the budget goes by the
/// large-blob path; nothing shared goes, and `store_bytes` matches.
#[test]
fn shared_members_go_a_page_at_a_time_and_a_large_blob_by_the_large_path() {
    let mut env = Env::new();
    let files: Vec<(String, String)> = (0..1100)
        .map(|i| (format!("f{i}"), format!("shared {i}")))
        .collect();
    let refs: Vec<(&str, &str)> = files
        .iter()
        .map(|(a, b)| (a.as_str(), b.as_str()))
        .collect();
    let mut kept = refs.clone();
    kept.push(("own", "only the kept one"));
    let keep = env.source(&kept, YOUNG);
    let gone = env.source(&refs, OLD);
    let big = env.source(&[("big", &"z".repeat(300_000))], YOUNG);
    let large = abandon_blob(&env, &big, "drop:big:1", true);
    env.trust_clock();
    let mut sections = 0;
    let mut unlinked = 0;
    for _ in 0..10 {
        let report = pass_budget(&env, 400_000);
        sections += report.sections;
        unlinked += report.unlinked;
        if !env.received(&gone)
            && env.count("SELECT count(*) FROM root WHERE id LIKE 'drop:%'") == 0
        {
            break;
        }
    }
    assert!(!env.received(&gone));
    assert!(env.received(&keep));
    assert!(!large.exists(), "the large blob went by its own path");
    assert!(unlinked >= 1);
    // more than one section: 1,100 shared rows are more than one page
    assert!(sections >= 2, "{sections}");
    assert_eq!(
        env.count("SELECT count(*) FROM root WHERE id LIKE 'drop:%'"),
        0
    );
    let m = env.receiver.manifest(&keep).unwrap().unwrap();
    assert!(m
        .object_manifest
        .entries
        .iter()
        .all(|e| env.receiver.has_blob(&e.hash)));
    assert_eq!(env.store_bytes(), env.files_on_disk());
}

/// (g)25, review round 1: a crash between the publication's checks and
/// its claim (the `receive:<S>` root made, no manifest file yet) leaves an
/// empty root that the start settles; the token's release then leaves no
/// claim, and the publication is not refused afterwards.
#[test]
fn a_crash_after_the_publication_check_is_finished_by_the_next_start() {
    let mut env = Env::new();
    let m = env.captured(&[("a", "crashes once")]);
    let token = env.receiver.begin_import().unwrap();
    env.ingest_with(&token, &m);
    crate::source::store::set_publish_fault(Some("after_receive_root"));
    let e = env
        .receiver
        .publish_received_with_token(&token, &m, None)
        .unwrap_err();
    crate::source::store::set_publish_fault(None);
    assert!(format!("{e:#}").contains("injected"), "{e:#}");
    let root = format!("receive:{}", SourceStore::import_token_id(&token));
    assert_eq!(
        env.count(&format!("SELECT count(*) FROM root WHERE id='{root}'")),
        1,
        "the crash left the root"
    );
    // the next start settles it, and the owner's end releases the token
    assert!(env.receiver.settle_empty_receive_roots().unwrap().is_some());
    env.receiver
        .release_import(SourceStore::import_token_id(&token))
        .unwrap();
    for _ in 0..3 {
        env.pass();
    }
    assert_eq!(env.count("SELECT count(*) FROM source_delete_claim"), 0);
    assert_eq!(
        env.count(&format!("SELECT count(*) FROM root WHERE id='{root}'")),
        0
    );
    // published again: not refused
    let token = env.receiver.begin_import().unwrap();
    env.ingest_with(&token, &m);
    env.receiver
        .publish_received_with_token(&token, &m, None)
        .unwrap();
    assert!(env.receiver.manifest(&m.source_id).unwrap().is_some());
}
