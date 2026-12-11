//! The resident's audit task: it follows the coordinator's event journal
//! and appends a record for each audited event that was committed.
//!
//! Nothing is written inside a database transaction (a rollback or a retry
//! would then lie or repeat); the journal is the record of what committed,
//! and this task reads it after the fact. Where it stands is a cursor file
//! beside the log (`<path>.cursor`, 0600, written by rename): the cluster
//! and the last event sequence number handled. A cursor of another cluster
//! or past the end of the journal (a database that was replaced) starts
//! again from the beginning; without one, the task starts from the
//! beginning of what the journal still holds. The cursor is written after
//! the lines, so a crash between the two repeats a few lines (at least
//! once, never lost).
//!
//! A failure never stops the resident: it is said once on the resident's
//! stderr (its log) and the next pass tries again from the cursor. While
//! `[audit]` is disabled nothing is read or written.

use super::mapping::{self, Facts};
use super::settings::Settings;
use crate::storage::CoordinatorStore;
use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// The events read at a time, and the pages of one pass.
const PAGE: u32 = 256;
const PAGES: u32 = 16;

/// What the source of a run says, by run id: its commit and its secret
/// files by name (`(None, [])` when it is not known).
pub type RunSourceFn = dyn Fn(&str) -> (Option<String>, Vec<String>) + Send + Sync;
pub type RunSource = Arc<RunSourceFn>;

pub fn cursor_path(live: &Path) -> PathBuf {
    let mut name = live.as_os_str().to_os_string();
    name.push(".cursor");
    PathBuf::from(name)
}

fn read_cursor(path: &Path, cluster: &str) -> Option<u64> {
    let text = std::fs::read_to_string(path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&text).ok()?;
    (value.get("cluster_id")?.as_str()? == cluster)
        .then(|| value.get("seq")?.as_u64())
        .flatten()
}

fn write_cursor(path: &Path, cluster: &str, seq: u64) -> std::io::Result<()> {
    let mut temporary = path.as_os_str().to_os_string();
    temporary.push(".tmp");
    let temporary = PathBuf::from(temporary);
    let _ = std::fs::remove_file(&temporary);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)?;
    file.write_all(
        serde_json::json!({"cluster_id": cluster, "seq": seq})
            .to_string()
            .as_bytes(),
    )?;
    file.sync_all()?;
    std::fs::rename(&temporary, path)
}

/// One pass: every audited event after the cursor, up to a bound.
pub fn pass(
    store: &CoordinatorStore,
    settings: &Settings,
    run_source: &RunSourceFn,
) -> Result<(), String> {
    if !settings.enabled {
        return Ok(());
    }
    let cluster = store.cluster_id().to_string();
    let origin = super::origin(Some(cluster.clone()));
    let cursor = cursor_path(&settings.path);
    let max = store.audit_max_seq().map_err(|e| e.to_string())?;
    let mut at = read_cursor(&cursor, &cluster)
        .filter(|seq| *seq <= max)
        .unwrap_or(0);
    let mut sources: HashMap<String, (Option<String>, Vec<String>)> = HashMap::new();
    // The cursor is rewritten (fsync + rename) only when it moves.
    let saved = std::cell::Cell::new(read_cursor(&cursor, &cluster));
    let save = |seq: u64| {
        if saved.get() == Some(seq) {
            return Ok(());
        }
        write_cursor(&cursor, &cluster, seq)
            .map_err(|e| format!("cursor {}: {e}", cursor.display()))?;
        saved.set(Some(seq));
        Ok(())
    };
    for _ in 0..PAGES {
        let page = store
            .audit_events(at, max, PAGE)
            .map_err(|e| e.to_string())?;
        for (event, facts) in &page {
            let mut facts: Facts = facts.clone();
            if let Some(run) = &event.run_id {
                let (commit, names) = sources
                    .entry(run.clone())
                    .or_insert_with(|| run_source(run))
                    .clone();
                facts.commit = commit;
                facts.secret_names = names;
            }
            if let Some(record) = mapping::record_of(event, &facts, &origin) {
                if let Err(e) = super::writer::append(settings, &record.line()) {
                    // what was written stays written; the next pass retries
                    // from here
                    let _ = save(at);
                    return Err(format!("{}: {e}", settings.path.display()));
                }
            }
            at = event.seq;
        }
        if page.len() < PAGE as usize {
            return save(max);
        }
        save(at)?;
    }
    Ok(())
}

/// The task: a pass every `cadence` until `stop`.
pub async fn run(
    coordinator: Arc<crate::coordinator::Coordinator>,
    state_dir: PathBuf,
    env: BTreeMap<String, String>,
    run_source: RunSource,
    cadence: Duration,
    mut stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut said: Option<String> = None;
    loop {
        tokio::select! {
            _ = stop.changed() => return Ok(()),
            _ = tokio::time::sleep(cadence) => {}
        }
        let (c, s, e, r) = (
            coordinator.clone(),
            state_dir.clone(),
            env.clone(),
            run_source.clone(),
        );
        let outcome = tokio::task::spawn_blocking(move || {
            let settings = super::load(&e, Some(&s))?;
            pass(c.store(), &settings, &*r)
        })
        .await
        .unwrap_or_else(|e| Err(format!("the audit pass panicked: {e}")));
        match outcome {
            Ok(()) => said = None,
            Err(message) => {
                if said.as_deref() != Some(&message) {
                    eprintln!("warning: audit log: {message}");
                }
                said = Some(message);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{AttemptId, PayloadHash, RunId, TaskId, WorkerId};
    use crate::state::{AttemptState, Exit, Outcome, Termination};
    use crate::storage::NewAttempt;
    use serde_json::json;

    const SECRET: &str = "planted-s3cr3t-value";

    /// A run whose spec, task spec and source hold a planted secret value,
    /// with one attempt that ran and failed and one that was stolen.
    fn store(dir: &Path) -> (CoordinatorStore, RunId, AttemptId) {
        let store = CoordinatorStore::open(dir, 1).unwrap();
        let (run, task, other) = (RunId::generate(), TaskId::generate(), TaskId::generate());
        let spec = json!({"origin":{"project":"acme/app","branch":"main","host":"h"},
            "env":{"API_TOKEN":SECRET},"argv":["--password",SECRET]});
        store.create_run(&run, None, None, &spec, 1_000).unwrap();
        for t in [&task, &other] {
            store
                .create_task(t, &run, &json!({"env":{"K":SECRET}}), 1_000)
                .unwrap();
        }
        let new = |task: &TaskId| NewAttempt {
            attempt_id: AttemptId::generate(),
            task_id: task.clone(),
            worker_id: WorkerId::parse("w1").unwrap(),
            payload_hash: PayloadHash::parse(&format!("sha256:{}", "a".repeat(64))).unwrap(),
            permit_id: None,
        };
        let a = store.create_attempt(new(&task), 2_000).unwrap().attempt_id;
        for to in [
            AttemptState::Preparing,
            AttemptState::Ready,
            AttemptState::Starting,
            AttemptState::Active,
            AttemptState::Finalizing,
        ] {
            store.transition_attempt(&a, to, 3_000).unwrap();
        }
        let failed = Termination::new(Outcome::Failed, Some(Exit::Code(2)), None).unwrap();
        store.finalize_attempt(&a, failed, 9_000).unwrap();
        let b = store.create_attempt(new(&other), 2_000).unwrap().attempt_id;
        store
            .begin_retire(&b, crate::scheduler::REASON_STEAL, 9_500)
            .unwrap();
        (store, run, a)
    }

    fn settings(dir: &Path) -> Settings {
        Settings {
            enabled: true,
            path: dir.join("audit").join("audit.jsonl"),
            max_bytes: 1 << 20,
            max_files: 2,
        }
    }

    fn source(_: &str) -> (Option<String>, Vec<String>) {
        (Some("c0ffee".into()), vec![".env".into()])
    }

    fn lines(s: &Settings) -> Vec<serde_json::Value> {
        std::fs::read_to_string(&s.path)
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    #[test]
    fn follows_the_journal_once_and_leaks_no_secret() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let (store, run, attempt) = store(&dir.path().join("state"));
        let s = settings(dir.path());
        pass(&store, &s, &source).unwrap();
        let text = std::fs::read_to_string(&s.path).unwrap();
        assert!(!text.contains(SECRET), "{text}");
        let got = lines(&s);
        let events: Vec<_> = got.iter().map(|r| r["event"].as_str().unwrap()).collect();
        assert_eq!(
            events,
            [
                "run.created",
                "attempt.started",
                "attempt.finished",
                "attempt.stolen"
            ]
        );
        assert_eq!(got[0]["run_id"], run.to_string());
        assert_eq!(got[0]["repo"], "acme/app");
        assert_eq!(got[0]["branch"], "main");
        assert_eq!(got[0]["commit"], "c0ffee");
        assert_eq!(got[0]["secret_names"], json!([".env"]));
        assert_eq!(got[0]["cluster_id"], store.cluster_id().to_string());
        let finished = &got[2];
        assert_eq!(finished["attempt_id"], attempt.to_string());
        assert_eq!(finished["worker_id"], "w1");
        assert_eq!(finished["outcome"], "failed");
        assert_eq!(finished["exit_code"], 2);
        assert_eq!(finished["duration_ms"], 7_000);
        assert_eq!(finished["ts"], "1970-01-01T00:00:09.000Z");
        assert_eq!(got[3]["reason"], "steal");
        let mode = std::fs::metadata(cursor_path(&s.path)).unwrap();
        assert_eq!(
            std::os::unix::fs::PermissionsExt::mode(&mode.permissions()) & 0o777,
            0o600
        );

        // nothing new: nothing written again, the cursor file not even replaced
        let inode = || {
            std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(cursor_path(&s.path)).unwrap())
        };
        let before = inode();
        pass(&store, &s, &source).unwrap();
        assert_eq!(inode(), before);
        assert_eq!(lines(&s).len(), 4);
        // another cluster's cursor starts again from the beginning
        write_cursor(&cursor_path(&s.path), "other", 3).unwrap();
        pass(&store, &s, &source).unwrap();
        assert_eq!(lines(&s).len(), 8);
        // a cursor past the end (a replaced database) too
        let cluster = store.cluster_id().to_string();
        write_cursor(&cursor_path(&s.path), &cluster, 1 << 40).unwrap();
        pass(&store, &s, &source).unwrap();
        assert_eq!(lines(&s).len(), 12);
    }

    #[test]
    fn disabled_writes_nothing_and_a_failure_is_reported() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let (store, _, _) = store(&dir.path().join("state"));
        let mut s = settings(dir.path());
        s.enabled = false;
        pass(&store, &s, &source).unwrap();
        assert!(!s.path.exists() && !cursor_path(&s.path).exists());
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, "").unwrap();
        s.enabled = true;
        s.path = blocker.join("audit.jsonl");
        assert!(pass(&store, &s, &source).is_err());
    }
}
