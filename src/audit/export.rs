//! `belt audit export`: the records, oldest first, as JSON lines (or one
//! JSON envelope with `--json`).
//!
//! `--source log` reads the rotated files, oldest first, then the live one,
//! opened under the log's lock (so a rotation cannot move a file mid-read; the lock is not held while reading, and waiting for it is bounded), and
//! skips a line that is not a record. A disabled log is an error that names
//! `--source db`. `--source db` reads the coordinator database read-only
//! (no resident needed) and builds the same records the resident would,
//! without the commit and secret file names (those come from the source
//! store, which it does not open).

use super::mapping;
use super::record::{parse_since, parse_ts};
use super::rotation;
use super::settings::MAX_MAX_FILES;
use crate::cli::{AuditExportArgs, AuditSource};
use crate::error::{ApiError, ErrorCode};
use serde_json::Value;
use std::collections::VecDeque;
use std::path::Path;

/// The newest `limit` records at or after `since`, oldest first.
struct Kept {
    since: u64,
    limit: Option<usize>,
    records: VecDeque<Value>,
}

impl Kept {
    fn offer(&mut self, record: Value) {
        let at = record.get("ts").and_then(Value::as_str).and_then(parse_ts);
        if at.is_none_or(|at| at < self.since) {
            return;
        }
        self.records.push_back(record);
        if self.limit.is_some_and(|limit| self.records.len() > limit) {
            self.records.pop_front();
        }
    }
}

/// How long the export waits for the log's lock, which it holds only while
/// it opens the files (a stopped writer must not hang it).
const LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

fn from_log(live: &Path, kept: &mut Kept) -> Result<(), ApiError> {
    from_log_within(live, kept, LOCK_WAIT)
}

/// Open every file under the lock (so a rotation cannot move one mid-read),
/// then read from the open descriptors after releasing it: a rename does not
/// affect them, and the writers are not held up by a slow or stopped reader.
fn from_log_within(
    live: &Path,
    kept: &mut Kept,
    wait: std::time::Duration,
) -> Result<(), ApiError> {
    let io = |e: std::io::Error| ApiError::new(ErrorCode::Internal, format!("audit log: {e}"));
    let lock = super::writer::lock_path(live);
    let held = match std::fs::OpenOptions::new().read(true).open(&lock) {
        Ok(file) => Some(crate::platform::flock::HeldLock::lock_within(file, wait).map_err(io)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(io(e)),
    };
    let mut files = Vec::new();
    for index in (0..=MAX_MAX_FILES).rev() {
        match std::fs::File::open(rotation::file(live, index)) {
            Ok(file) => files.push(file),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io(e)),
        }
    }
    drop(held);
    for mut file in files {
        let mut text = Vec::new();
        std::io::Read::read_to_end(&mut file, &mut text).map_err(io)?;
        for line in text.split(|b| *b == b'\n') {
            if let Ok(value @ Value::Object(_)) = serde_json::from_slice::<Value>(line) {
                kept.offer(value);
            }
        }
    }
    Ok(())
}

fn from_db(spec: &crate::service::bootstrap::Spec, kept: &mut Kept) -> Result<(), ApiError> {
    let db = |e: crate::storage::StorageError| {
        ApiError::new(ErrorCode::Internal, format!("coordinator database: {e}"))
    };
    let store = crate::storage::CoordinatorStore::open_read_only(&spec.state_dir).map_err(db)?;
    let origin = super::origin(Some(store.cluster_id().to_string()));
    let max = store.audit_max_seq().map_err(db)?;
    let mut at = 0;
    loop {
        let page = store.audit_events(at, max, 1024).map_err(db)?;
        let Some((last, _)) = page.last() else {
            return Ok(());
        };
        at = last.seq;
        for (event, facts) in &page {
            if let Some(record) = mapping::record_of(event, facts, &origin) {
                kept.offer(serde_json::to_value(record).expect("a record serializes"));
            }
        }
    }
}

fn export(args: &AuditExportArgs) -> Result<Vec<Value>, ApiError> {
    let invalid = |m: String| ApiError::new(ErrorCode::InvalidInput, m);
    let since = match &args.since {
        Some(text) => parse_since(text, crate::platform::clock::wall_ms()).map_err(invalid)?,
        None => 0,
    };
    let mut kept = Kept {
        since,
        limit: args.limit,
        records: VecDeque::new(),
    };
    let env = super::process_env();
    match args.source {
        AuditSource::Log => {
            let spec = crate::service::context::runtime_spec(&env).ok();
            let settings =
                super::load(&env, spec.as_ref().map(|s| s.state_dir.as_path())).map_err(invalid)?;
            if !settings.enabled {
                return Err(invalid(
                    "the audit log is disabled (set [audit] enabled = true in the user config); \
                     belt audit export --source db reads the runs the coordinator still holds"
                        .into(),
                ));
            }
            from_log(&settings.path, &mut kept)?;
        }
        AuditSource::Db => {
            let spec = crate::service::context::runtime_spec(&env)?;
            from_db(&spec, &mut kept)?;
        }
    }
    Ok(kept.records.into())
}

pub fn command(args: &AuditExportArgs, json: bool) -> i32 {
    match export(args) {
        Ok(records) => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":true,"result":{"records":records}})
                );
            } else {
                for record in records {
                    println!("{record}");
                }
            }
            crate::cli::exit::SUCCESS
        }
        Err(error) => crate::cli::not_yet(json, error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_newest_records_since() {
        let mut kept = Kept {
            since: 1000,
            limit: Some(2),
            records: VecDeque::new(),
        };
        for (i, ts) in [
            "1970-01-01T00:00:00.999Z",
            "1970-01-01T00:00:01.000Z",
            "1970-01-01T00:00:02.000Z",
            "bad",
            "1970-01-01T00:00:03.000Z",
        ]
        .iter()
        .enumerate()
        {
            kept.offer(serde_json::json!({"ts": ts, "i": i}));
        }
        kept.offer(serde_json::json!({"i": 9}));
        let got: Vec<_> = kept
            .records
            .iter()
            .map(|r| r["i"].as_u64().unwrap())
            .collect();
        assert_eq!(got, vec![2, 4]);
    }

    #[test]
    fn reads_rotated_files_oldest_first_and_skips_junk() {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("audit.jsonl");
        let line = |i: u32| format!("{{\"ts\":\"1970-01-01T00:00:0{i}.000Z\",\"i\":{i}}}\n");
        std::fs::write(rotation::file(&live, 2), line(1)).unwrap();
        std::fs::write(
            rotation::file(&live, 1),
            format!("{}not json\n[1]\n", line(2)),
        )
        .unwrap();
        std::fs::write(&live, format!("{}{{\"ts\":", line(3))).unwrap();
        let mut kept = Kept {
            since: 0,
            limit: None,
            records: VecDeque::new(),
        };
        from_log(&live, &mut kept).unwrap();
        let got: Vec<_> = kept
            .records
            .iter()
            .map(|r| r["i"].as_u64().unwrap())
            .collect();
        assert_eq!(got, vec![1, 2, 3]);
    }

    #[test]
    fn a_stuck_lock_holder_is_an_error_not_a_hang() {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("audit.jsonl");
        std::fs::write(&live, "{\"ts\":\"1970-01-01T00:00:01.000Z\"}\n").unwrap();
        let lock = super::super::writer::lock_path(&live);
        std::fs::write(&lock, "").unwrap();
        let holder =
            crate::platform::flock::HeldLock::try_lock(std::fs::File::open(&lock).unwrap())
                .unwrap();
        let mut kept = Kept {
            since: 0,
            limit: None,
            records: VecDeque::new(),
        };
        let err =
            from_log_within(&live, &mut kept, std::time::Duration::from_millis(80)).unwrap_err();
        assert!(format!("{err:?}").contains("audit log"), "{err:?}");
        assert!(kept.records.is_empty());
        drop(holder);
        from_log_within(&live, &mut kept, std::time::Duration::from_secs(5)).unwrap();
        assert_eq!(kept.records.len(), 1);
    }
}
