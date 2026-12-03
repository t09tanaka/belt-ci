//! The service containers of CI tasks: how the worker marks them and when it
//! removes them.
//!
//! local-ci starts the `services:` of a job inside the attempt's supervisor
//! and removes them when the task ends. A supervisor that is killed takes
//! nothing down, so every container the worker has local-ci start carries
//! the labels of [`labels`] (`belt.worker`, `belt.run`, `belt.task`,
//! `belt.attempt`), and the worker removes what its attempts left:
//!
//! - for an ended attempt that has a pending record ([`mark`]): one is
//!   written before the supervisor of an attempt with services starts. The
//!   agent's tick hands the records to one background thread (at most one
//!   pass in flight, never under a shard lock), which sweeps each record of
//!   an ended attempt at most once a [`RETRY_MS`]. A record goes only after
//!   two sweeps that succeeded, the second at least a [`RETRY_MS`] after the
//!   first ([`settle`]): a `docker run` still in flight when the supervisor
//!   was killed may create its container after the first. The second pass
//!   removes what it finds and the record goes; there is no third. A record
//!   older than [`PENDING_MAX_AGE_MS`] (7 days) whose sweep still fails is
//!   dropped with a warning in the journal. The same pass deletes the
//!   `.tmp` files a [`mark`] cut short left, once older than
//!   [`TMP_MAX_AGE`] (1 hour);
//! - when a supervisor starts the task of an attempt (an earlier supervisor
//!   of it is gone: one that died before it launched a step leaves the
//!   attempt `Ready`, and the next one runs it again);
//! - when the agent starts, for a worker that has ever run a task with
//!   services ([`pending_dir`] exists).
//!
//! The ownership rule ([`removable`]) is applied to the labels docker prints,
//! not only through the query's filters: a container is removed only when its
//! `belt.worker` is this worker and its `belt.attempt` is one this worker's
//! own store (or pending record) says has ended. A container without the
//! label (standalone local-ci's carry only `local-ci=1`), another worker's,
//! or one of an attempt this worker does not know is never touched.

use crate::service::doctor::{find_on_path, Runner};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub const WORKER: &str = "belt.worker";
pub const RUN: &str = "belt.run";
pub const TASK: &str = "belt.task";
pub const ATTEMPT: &str = "belt.attempt";

/// How long one docker command of a sweep may take.
pub const COMMAND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// A pending record is tried again at most this often.
pub const RETRY_MS: u64 = 60_000;
/// A pending record whose sweep has not succeeded for this long is dropped
/// (with an `agent_service_containers_dropped` event): an engine that has not
/// answered for a week is not waited for any more. Its containers are then
/// left to a person: once the store row of the attempt is retired, the
/// attempt is unknown to this worker and no sweep (the start's included)
/// removes them.
pub const PENDING_MAX_AGE_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// A `.tmp` file of [`mark`] older than this is what a crash left; the sweep
/// pass deletes it.
pub const TMP_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// The labels of every service container of one attempt.
pub fn labels(worker: &str, run: &str, task: &str, attempt: &str) -> BTreeMap<String, String> {
    [
        (WORKER, worker),
        (RUN, run),
        (TASK, task),
        (ATTEMPT, attempt),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect()
}

/// What may be done with the containers of an attempt, as this worker knows
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    /// Ended (terminal), or its supervisor is known to be gone: its
    /// containers may go.
    Ended,
    /// Runs, or may: its containers stay.
    Live,
    /// Not an attempt of this worker's store: its containers stay.
    Unknown,
}

/// The ownership rule: only this worker's label, and only an ended attempt.
pub fn removable(worker: Option<&str>, attempt: Option<&str>, me: &str, fate: Fate) -> bool {
    worker == Some(me) && attempt.is_some_and(|a| !a.is_empty()) && fate == Fate::Ended
}

/// The filters of a sweep's query: always this worker, and one attempt when
/// given.
pub fn query_args(me: &str, attempt: Option<&str>) -> Vec<String> {
    let mut args: Vec<String> = ["ps", "-a", "--no-trunc"]
        .into_iter()
        .map(String::from)
        .collect();
    args.push("--filter".into());
    args.push(format!("label={WORKER}={me}"));
    if let Some(attempt) = attempt {
        args.push("--filter".into());
        args.push(format!("label={ATTEMPT}={attempt}"));
    }
    args.push("--format".into());
    args.push(format!(
        "{{{{.ID}}}} {{{{.Label \"{WORKER}\"}}}} {{{{.Label \"{ATTEMPT}\"}}}}"
    ));
    args
}

fn valid_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Remove the containers of `me` (of `attempt` only, when given) that
/// [`removable`] allows, `fate` saying what each attempt is. Returns how
/// many were removed; an error when docker could not be asked or a removal
/// failed (the caller tries again later).
pub fn sweep(
    runner: &mut dyn Runner,
    env: &BTreeMap<String, String>,
    me: &str,
    attempt: Option<&str>,
    fate: &dyn Fn(&str) -> Fate,
) -> Result<usize, String> {
    if me.is_empty() {
        return Err("no worker identity to sweep by".into());
    }
    let docker =
        find_on_path(env, "docker").ok_or("no docker client in the worker's environment")?;
    let args = query_args(me, attempt);
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let (code, out) = runner
        .run(&docker, &refs, env)
        .ok_or("docker did not answer the query in time")?;
    if code != 0 {
        return Err(format!("docker ps exited with {code}"));
    }
    let mut removed = 0;
    for line in out.lines() {
        let mut parts = line.split(' ');
        let (Some(id), worker, found) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        if !valid_id(id) {
            continue;
        }
        // The filters asked for these labels; they are checked again here.
        if attempt.is_some_and(|a| found != Some(a)) {
            continue;
        }
        let fate = found.map_or(Fate::Unknown, fate);
        if !removable(worker, found, me, fate) {
            continue;
        }
        match runner.run(&docker, &["rm", "-f", "--", id], env) {
            Some((0, _)) => removed += 1,
            Some((code, _)) => return Err(format!("docker rm exited with {code}")),
            None => return Err("docker rm did not answer in time".into()),
        }
    }
    Ok(removed)
}

/// Where the pending records are: one file per attempt that has (or had)
/// services, named by its id, holding the wall-clock ms it was written at.
pub fn pending_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("service-containers")
}

fn record(state_dir: &Path, attempt: &str) -> PathBuf {
    pending_dir(state_dir).join(attempt)
}

/// Record that `attempt` may leave containers, before anything can start
/// them. Kept when it is there already.
pub fn mark(state_dir: &Path, attempt: &str, now_ms: u64) -> std::io::Result<()> {
    let path = record(state_dir, attempt);
    if path.exists() {
        return Ok(());
    }
    std::fs::create_dir_all(pending_dir(state_dir))?;
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, now_ms.to_string())?;
    std::fs::rename(&tmp, &path)
}

pub fn is_marked(state_dir: &Path, attempt: &str) -> bool {
    record(state_dir, attempt).is_file()
}

pub fn clear(state_dir: &Path, attempt: &str) {
    let _ = std::fs::remove_file(record(state_dir, attempt));
}

/// Every pending record: the attempt and when it was written (0 when it
/// cannot be read, so an unreadable one ages out).
pub fn pending(state_dir: &Path) -> Vec<(String, u64)> {
    let Ok(rd) = std::fs::read_dir(pending_dir(state_dir)) else {
        return Vec::new();
    };
    rd.flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_file()))
        .filter_map(|e| {
            let name = e.file_name().to_str()?.to_string();
            if name.ends_with(".tmp") {
                return None;
            }
            let at = read(&e.path()).0;
            Some((name, at))
        })
        .collect()
}

/// A record's text: when it was written, and when a sweep of it first
/// succeeded (0 when it cannot be read, so an unreadable one ages out).
fn read(path: &Path) -> (u64, Option<u64>) {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let mut parts = text.split_whitespace();
    let at = parts.next().and_then(|t| t.parse().ok()).unwrap_or(0);
    (at, parts.next().and_then(|t| t.parse().ok()))
}

/// After a sweep of `attempt` that succeeded at `now_ms`: whether the record
/// may go now. The first success is written into the record and keeps it;
/// a later one, at least a [`RETRY_MS`] after it, clears it.
pub fn settle(state_dir: &Path, attempt: &str, now_ms: u64) -> std::io::Result<bool> {
    let path = record(state_dir, attempt);
    let (at, first) = read(&path);
    match first {
        Some(first) if now_ms.saturating_sub(first) >= RETRY_MS => {
            clear(state_dir, attempt);
            Ok(true)
        }
        Some(_) => Ok(false),
        None => {
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, format!("{at} {now_ms}"))?;
            std::fs::rename(&tmp, &path)?;
            Ok(false)
        }
    }
}

/// Delete the `.tmp` files of the pending records older than [`TMP_MAX_AGE`]
/// at `now` (a write that is under way is younger).
pub fn remove_stale_tmp(state_dir: &Path, now: std::time::SystemTime) {
    let Ok(rd) = std::fs::read_dir(pending_dir(state_dir)) else {
        return;
    };
    for e in rd.flatten() {
        if !e.file_name().to_string_lossy().ends_with(".tmp") {
            continue;
        }
        let old = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|at| now.duration_since(at).ok())
            .is_some_and(|age| age > TMP_MAX_AGE);
        if old && e.file_type().is_ok_and(|t| t.is_file()) {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

/// Whether a record written at `at_ms` is too old to keep at `now_ms`.
pub fn expired(at_ms: u64, now_ms: u64) -> bool {
    now_ms.saturating_sub(at_ms) > PENDING_MAX_AGE_MS
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A docker that answers `ps` with `listing` and records every call.
    struct Fake {
        listing: String,
        calls: Vec<Vec<String>>,
        answer: bool,
    }

    impl Runner for Fake {
        fn run(
            &mut self,
            _: &Path,
            arguments: &[&str],
            _: &BTreeMap<String, String>,
        ) -> Option<(i32, String)> {
            self.calls
                .push(arguments.iter().map(|a| a.to_string()).collect());
            if !self.answer {
                return None;
            }
            Some(match arguments.first() {
                Some(&"ps") => (0, self.listing.clone()),
                _ => (0, String::new()),
            })
        }
    }

    fn env_with_docker() -> (tempfile::TempDir, BTreeMap<String, String>) {
        use std::os::unix::fs::PermissionsExt;
        let dir = crate::test_tmp::tempdir().unwrap();
        let docker = dir.path().join("docker");
        std::fs::write(&docker, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&docker, std::fs::Permissions::from_mode(0o755)).unwrap();
        let env = [("PATH".to_string(), dir.path().display().to_string())].into();
        (dir, env)
    }

    fn id(c: char) -> String {
        std::iter::repeat_n(c, 64).collect()
    }

    fn removed(fake: &Fake) -> Vec<String> {
        fake.calls
            .iter()
            .filter(|c| c[0] == "rm")
            .map(|c| c.last().unwrap().clone())
            .collect()
    }

    #[test]
    fn the_labels_name_the_worker_run_task_and_attempt() {
        let l = labels("w1", "r1", "t1", "a1");
        assert_eq!(l[WORKER], "w1");
        assert_eq!(l[RUN], "r1");
        assert_eq!(l[TASK], "t1");
        assert_eq!(l[ATTEMPT], "a1");
        assert_eq!(l.len(), 4);
    }

    #[test]
    fn the_query_filters_by_this_worker_and_the_attempt() {
        assert_eq!(
            query_args("w1", Some("a1")),
            [
                "ps",
                "-a",
                "--no-trunc",
                "--filter",
                "label=belt.worker=w1",
                "--filter",
                "label=belt.attempt=a1",
                "--format",
                "{{.ID}} {{.Label \"belt.worker\"}} {{.Label \"belt.attempt\"}}",
            ]
        );
        let all = query_args("w1", None);
        assert!(all.contains(&"label=belt.worker=w1".to_string()));
        assert!(!all.iter().any(|a| a.contains("belt.attempt=")));
    }

    #[test]
    fn only_this_workers_containers_of_ended_attempts_are_removed() {
        let (_dir, env) = env_with_docker();
        let listing = [
            format!("{} w1 ended", id('a')),
            // Another worker's (a filter that was not applied is no licence).
            format!("{} w2 ended", id('b')),
            // No belt label at all: a standalone local-ci container.
            format!("{}  ", id('c')),
            // An attempt this worker's store does not know.
            format!("{} w1 stranger", id('d')),
            // An attempt that still runs.
            format!("{} w1 running", id('e')),
            // Not a complete id.
            "abc w1 ended".to_string(),
        ]
        .join("\n");
        let mut fake = Fake {
            listing,
            calls: Vec::new(),
            answer: true,
        };
        let fate = |a: &str| match a {
            "ended" => Fate::Ended,
            "running" => Fate::Live,
            _ => Fate::Unknown,
        };
        assert_eq!(sweep(&mut fake, &env, "w1", None, &fate), Ok(1));
        assert_eq!(removed(&fake), [id('a')]);
        assert_eq!(fake.calls[0], query_args("w1", None));
    }

    #[test]
    fn an_attempt_sweep_removes_only_that_attempts_containers() {
        let (_dir, env) = env_with_docker();
        let mut fake = Fake {
            listing: format!("{} w1 a1\n{} w1 a2", id('a'), id('b')),
            calls: Vec::new(),
            answer: true,
        };
        let fate = |_: &str| Fate::Ended;
        assert_eq!(sweep(&mut fake, &env, "w1", Some("a1"), &fate), Ok(1));
        assert_eq!(removed(&fake), [id('a')]);
        assert_eq!(fake.calls[0], query_args("w1", Some("a1")));
    }

    #[test]
    fn an_engine_that_does_not_answer_is_an_error_and_nothing_is_removed() {
        let (_dir, env) = env_with_docker();
        let mut fake = Fake {
            listing: String::new(),
            calls: Vec::new(),
            answer: false,
        };
        assert!(sweep(&mut fake, &env, "w1", None, &|_| Fate::Ended).is_err());
        assert!(removed(&fake).is_empty());
        // Without a docker client nothing is asked at all.
        let mut fake = Fake {
            listing: String::new(),
            calls: Vec::new(),
            answer: true,
        };
        let none = [("PATH".to_string(), "/nonexistent".to_string())].into();
        assert!(sweep(&mut fake, &none, "w1", None, &|_| Fate::Ended).is_err());
        assert!(fake.calls.is_empty());
        assert!(sweep(&mut fake, &env, "", None, &|_| Fate::Ended).is_err());
    }

    #[test]
    fn the_ownership_rule() {
        assert!(removable(Some("w"), Some("a"), "w", Fate::Ended));
        assert!(!removable(Some("w"), Some("a"), "w", Fate::Live));
        assert!(!removable(Some("w"), Some("a"), "w", Fate::Unknown));
        assert!(!removable(Some("x"), Some("a"), "w", Fate::Ended));
        assert!(!removable(None, Some("a"), "w", Fate::Ended));
        assert!(!removable(Some("w"), None, "w", Fate::Ended));
        assert!(!removable(Some("w"), Some(""), "w", Fate::Ended));
    }

    #[test]
    fn a_record_goes_only_after_a_second_successful_sweep_a_minute_later() {
        let dir = crate::test_tmp::tempdir().unwrap();
        mark(dir.path(), "a1", 1_000).unwrap();
        assert!(!settle(dir.path(), "a1", 5_000).unwrap());
        assert!(is_marked(dir.path(), "a1"));
        // The written time is kept, so the record still ages out.
        assert_eq!(pending(dir.path()), [("a1".to_string(), 1_000)]);
        assert!(!settle(dir.path(), "a1", 5_000 + RETRY_MS - 1).unwrap());
        assert!(is_marked(dir.path(), "a1"));
        assert!(settle(dir.path(), "a1", 5_000 + RETRY_MS).unwrap());
        assert!(!is_marked(dir.path(), "a1"));
    }

    #[test]
    fn only_a_tmp_file_older_than_an_hour_is_removed() {
        let dir = crate::test_tmp::tempdir().unwrap();
        mark(dir.path(), "a1", 1_000).unwrap();
        let tmp = pending_dir(dir.path()).join("a2.tmp");
        std::fs::write(&tmp, "1").unwrap();
        let written = std::fs::metadata(&tmp).unwrap().modified().unwrap();
        remove_stale_tmp(dir.path(), written + TMP_MAX_AGE);
        assert!(tmp.exists());
        remove_stale_tmp(
            dir.path(),
            written + TMP_MAX_AGE + std::time::Duration::from_secs(1),
        );
        assert!(!tmp.exists());
        assert!(is_marked(dir.path(), "a1"));
    }

    #[test]
    fn a_record_is_kept_until_cleared_and_ages_out_after_a_week() {
        let dir = crate::test_tmp::tempdir().unwrap();
        assert!(pending(dir.path()).is_empty());
        mark(dir.path(), "a1", 1_000).unwrap();
        // Marking again keeps the first time.
        mark(dir.path(), "a1", 9_000).unwrap();
        assert!(is_marked(dir.path(), "a1"));
        assert_eq!(pending(dir.path()), [("a1".to_string(), 1_000)]);
        assert!(!expired(1_000, 1_000 + PENDING_MAX_AGE_MS));
        assert!(expired(1_000, 1_001 + PENDING_MAX_AGE_MS));
        clear(dir.path(), "a1");
        assert!(!is_marked(dir.path(), "a1"));
        assert!(pending(dir.path()).is_empty());
        assert!(pending_dir(dir.path()).is_dir());
    }
}
