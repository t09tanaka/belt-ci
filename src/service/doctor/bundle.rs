//! `belt doctor --bundle <PATH>`: the doctor result and the facts a bug report
//! needs, in one `.tar.gz` that is safe to attach to an issue.
//!
//! The archive is built from an allowlist of in-memory entries (below); no
//! file or directory is ever added from disk, so nothing that is not listed
//! here can get in. The cluster key, the secrets vault and `~/.ssh` are never
//! opened for their content (the cluster key is read only to know which
//! strings to scrub). Every entry is redacted by [`super::redact`] and then
//! scrubbed once more for every known secret.
//!
//! The file is made with mode 0600 from the start (a temporary file in the
//! destination directory, synced, then linked into place) and an existing
//! path is never overwritten.

use super::redact::{self, Redactor};
use crate::error::{ApiError, ErrorCode};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Every entry is under this directory name.
const DIR: &str = "belt-doctor-bundle";
/// The part of `resident.log` that is kept: the last lines, within a size.
const LOG_TAIL_BYTES: u64 = 256 * 1024;
const LOG_TAIL_LINES: usize = 2000;
/// A cluster key file is a line of hex; anything larger is not read.
const KEY_FILE_LIMIT: u64 = 4096;
const CONFIG_LIMIT: u64 = 1 << 20;

/// Everything the archive is made from, handed in so that the builder reads
/// no process state.
pub struct Sources {
    pub env: BTreeMap<String, String>,
    /// The doctor report as JSON, or why it could not be made.
    pub doctor: Result<Value, ApiError>,
    pub state_dir: Option<PathBuf>,
    pub cluster_key_path: Option<PathBuf>,
    pub config_path: Option<PathBuf>,
    pub log_path: Option<PathBuf>,
    pub kernel_release: Option<String>,
    pub build: String,
    pub created_unix: u64,
}

pub struct Entry {
    pub name: String,
    pub bytes: Vec<u8>,
}

fn read_limited(path: &Path, limit: u64) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .ok()?
        .take(limit)
        .read_to_end(&mut bytes)
        .ok()?;
    Some(bytes)
}

/// The last lines of the file, at most `LOG_TAIL_BYTES` of it.
fn read_tail(path: &Path) -> Option<String> {
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let cut = len > LOG_TAIL_BYTES;
    file.seek(SeekFrom::Start(len.saturating_sub(LOG_TAIL_BYTES)))
        .ok()?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).ok()?;
    let text = String::from_utf8_lossy(&bytes);
    let mut lines: Vec<&str> = text.lines().collect();
    if cut && !lines.is_empty() {
        lines.remove(0); // the first line is cut in the middle
    }
    let from = lines.len().saturating_sub(LOG_TAIL_LINES);
    Some(lines[from..].join("\n"))
}

/// Size and row counts of the coordinator database, opened read-only.
fn database(state_dir: &Path) -> Value {
    let path = state_dir.join("coordinator.db");
    let Ok(meta) = std::fs::metadata(&path) else {
        return json!({"present": false});
    };
    let wal = std::fs::metadata(state_dir.join("coordinator.db-wal")).map(|m| m.len());
    let mut out = json!({"present": true, "size_bytes": meta.len(), "wal_bytes": wal.ok()});
    match row_counts(&path) {
        Ok(tables) => out["tables"] = Value::Array(tables),
        Err(e) => out["error"] = Value::String(e.to_string()),
    }
    out
}

fn row_counts(path: &Path) -> rusqlite::Result<Vec<Value>> {
    use rusqlite::{Connection, OpenFlags};
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(std::time::Duration::from_secs(2))?;
    let names: Vec<String> = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' \
             AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    names
        .into_iter()
        .map(|name| {
            let rows: i64 = conn.query_row(
                &format!("SELECT count(*) FROM \"{}\"", name.replace('"', "\"\"")),
                [],
                |r| r.get(0),
            )?;
            Ok(json!({"name": name, "rows": rows}))
        })
        .collect()
}

fn json_entry(name: &str, value: &Value) -> Entry {
    let mut bytes = serde_json::to_vec_pretty(value).unwrap_or_default();
    bytes.push(b'\n');
    Entry {
        name: name.into(),
        bytes,
    }
}

/// The fields of each `[[workers]]` of the (already redacted) configuration
/// that say how work is placed.
fn worker_list(config: &toml::Table) -> Value {
    const FIELDS: [&str; 7] = [
        "id",
        "ssh",
        "binary",
        "labels",
        "priority",
        "service_mode",
        "ephemeral",
    ];
    let workers = config
        .get("workers")
        .and_then(toml::Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    Value::Array(
        workers
            .iter()
            .filter_map(toml::Value::as_table)
            .map(|w| {
                let kept: serde_json::Map<String, Value> = FIELDS
                    .iter()
                    .filter_map(|f| {
                        let v = serde_json::to_value(w.get(*f)?).ok()?;
                        Some(((*f).to_owned(), v))
                    })
                    .collect();
                Value::Object(kept)
            })
            .collect(),
    )
}

/// What the manifest says each entry is, in archive order.
const CONTENTS: &[(&str, &str)] = &[
    (
        "doctor.json",
        "the doctor report (or why it failed), redacted",
    ),
    (
        "system.json",
        "belt version, build, OS, architecture, kernel",
    ),
    (
        "environment.json",
        "names of environment variables (no values) and PATH entries",
    ),
    (
        "workers.json",
        "registered workers: id, host, labels, priority, service mode",
    ),
    (
        "config.toml",
        "the user configuration, redacted, without comments",
    ),
    (
        "resident.log.tail",
        "the end of the resident's log, redacted",
    ),
    (
        "database.json",
        "size and row counts of the coordinator database",
    ),
];

fn manifest(have: &[String], notes: &[String]) -> String {
    let mut out = String::from(
        "belt doctor --bundle\n\nThis archive holds only the entries listed below.\n\nEntries:\n",
    );
    for (name, what) in CONTENTS {
        if have.iter().any(|h| h == name) {
            out.push_str(&format!("  {name}: {what}\n"));
        }
    }
    out.push_str("  MANIFEST.txt: this file\n\nNot in it, by design: the cluster key, the secrets vault,\nSSH keys, environment variable values, any other file.\n");
    out.push_str(
        "\nRedacted: the home directory becomes ~; values of secret-looking names\n(token, secret, password, key, credential, auth, ...) become ***;\nthe user part of ssh destinations and URLs is dropped; every known secret\nvalue (cluster key, secret environment variables) is replaced by ***.\n",
    );
    if !notes.is_empty() {
        out.push_str("\nNotes:\n");
        for note in notes {
            out.push_str(&format!("  {note}\n"));
        }
    }
    out
}

/// The archive's entries (names under `belt-doctor-bundle/`), all redacted.
pub fn entries(src: &Sources) -> Vec<Entry> {
    let mut homes: Vec<String> = Vec::new();
    if let Some(home) = src.env.get("HOME") {
        homes.push(home.clone());
        if let Ok(real) = std::fs::canonicalize(home) {
            homes.push(real.to_string_lossy().into_owned());
        }
    }
    let mut secrets = redact::env_secret_patterns(&src.env);
    if let Some(key) = src
        .cluster_key_path
        .as_deref()
        .and_then(|p| read_limited(p, KEY_FILE_LIMIT))
    {
        secrets.extend(redact::secret_patterns(&key));
    }
    let redactor = Redactor::new(&homes, secrets);
    let mut notes = Vec::new();
    let mut out: Vec<Entry> = Vec::new();

    let report = match &src.doctor {
        Ok(report) => report.clone(),
        Err(e) => json!({
            "schema_version": 1,
            "ok": false,
            "error": {"code": e.code, "message": e.message},
        }),
    };
    out.push(json_entry("doctor.json", &redactor.json(&report)));
    out.push(json_entry(
        "system.json",
        &redactor.json(&json!({
            "belt": src.build,
            "os": std::env::consts::OS,
            "family": std::env::consts::FAMILY,
            "arch": std::env::consts::ARCH,
            "kernel_release": src.kernel_release,
            "created_unix": src.created_unix,
        })),
    ));
    out.push(json_entry(
        "environment.json",
        &redactor.json(&json!({
            "names": src.env.keys().collect::<Vec<_>>(),
            "path": src.env.get("PATH").map(|p| p.split(':').collect::<Vec<_>>()),
        })),
    ));

    let config = src
        .config_path
        .as_deref()
        .and_then(|p| read_limited(p, CONFIG_LIMIT));
    match config.as_deref().map(String::from_utf8_lossy) {
        None => notes.push("config.toml: not present or not readable".to_owned()),
        Some(text) => match redactor.toml_table(&text) {
            None => notes.push("config.toml: left out, it does not parse".to_owned()),
            Some(table) => {
                out.push(json_entry("workers.json", &worker_list(&table)));
                if let Ok(text) = toml::to_string(&table) {
                    out.push(Entry {
                        name: "config.toml".into(),
                        bytes: text.into_bytes(),
                    });
                }
            }
        },
    }
    match src.log_path.as_deref().and_then(read_tail) {
        None => notes.push("resident.log.tail: no log".to_owned()),
        Some(tail) => out.push(Entry {
            name: "resident.log.tail".into(),
            bytes: redactor.text(&tail).into_bytes(),
        }),
    }
    match src.state_dir.as_deref() {
        None => notes.push("database.json: no state directory".to_owned()),
        Some(dir) => out.push(json_entry("database.json", &redactor.json(&database(dir)))),
    }
    let have: Vec<String> = out.iter().map(|e| e.name.clone()).collect();
    out.push(Entry {
        name: "MANIFEST.txt".into(),
        bytes: redactor.text(&manifest(&have, &notes)).into_bytes(),
    });
    // The last line of defence: nothing known to be secret gets through, whatever
    // the entry was made from.
    out.into_iter()
        .map(|e| Entry {
            name: format!("{DIR}/{}", e.name),
            bytes: redactor.scrub(&e.bytes),
        })
        .collect()
}

/// Write `entries` as a `.tar.gz` at `dest`: mode 0600 from creation, owner
/// and group 0, no names. Refuses to replace an existing path.
pub fn write_archive(dest: &Path, entries: &[Entry], mtime: u64) -> std::io::Result<()> {
    if std::fs::symlink_metadata(dest).is_ok() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!("{} exists; refusing to overwrite it", dest.display()),
        ));
    }
    let dir = match dest.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    // Mode 0600 from the start, named by the temporary-file rule so that a
    // crash leaves nothing another belt cannot prove abandoned and remove.
    let tmp = crate::platform::owned_temp::file_in(dir)?;
    let gz = flate2::write::GzEncoder::new(tmp.as_file(), flate2::Compression::default());
    let mut tar = tar::Builder::new(gz);
    for entry in entries {
        let mut header = tar::Header::new_gnu();
        header.set_size(entry.bytes.len() as u64);
        header.set_mode(0o600);
        header.set_uid(0);
        header.set_gid(0);
        header.set_username("")?;
        header.set_groupname("")?;
        header.set_mtime(mtime);
        header.set_entry_type(tar::EntryType::Regular);
        tar.append_data(&mut header, &entry.name, entry.bytes.as_slice())?;
    }
    tar.into_inner()?.finish()?.flush()?;
    tmp.as_file().sync_all()?;
    tmp.persist_noclobber(dest).map_err(|e| e.error)?;
    Ok(())
}

fn kernel_release() -> Option<String> {
    let out = std::process::Command::new("uname")
        .arg("-r")
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn failure(json: bool, error: &ApiError) -> i32 {
    crate::cli::not_yet(json, error.clone())
}

/// The command. The bundle is made whether or not the doctor checks pass, or
/// even run; the exit code is the doctor's.
pub fn command(path: &Path, json: bool) -> i32 {
    let env = super::process_env();
    let doctor = super::collect(&env);
    let spec = super::super::group::load_spec(&env).ok();
    let log_path = super::super::worker_service::Paths::resolve(&env)
        .ok()
        .and_then(|p| {
            p.input
                .parent()
                .map(|d| d.join(super::super::bootstrap::RESIDENT_LOG))
        });
    let created_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let verdict = match &doctor {
        Ok(report) => report.problem(),
        Err(e) => Some((e.code, e.message.clone())),
    };
    let sources = Sources {
        config_path: crate::config::paths::user_config_path(&env).ok(),
        doctor: doctor.and_then(|r| {
            serde_json::to_value(&r).map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))
        }),
        state_dir: spec.as_ref().map(|s| s.state_dir.clone()),
        cluster_key_path: spec.as_ref().map(|s| s.cluster_key_path.clone()),
        log_path,
        kernel_release: kernel_release(),
        build: crate::workspace::embedded::BUILD_ID.to_owned(),
        created_unix,
        env,
    };
    let entries = entries(&sources);
    if let Err(e) = write_archive(path, &entries, created_unix) {
        let code = if e.kind() == std::io::ErrorKind::AlreadyExists {
            ErrorCode::InvalidInput
        } else {
            ErrorCode::Internal
        };
        return failure(
            json,
            &ApiError::new(
                code,
                format!("cannot write the bundle {}: {e}", path.display()),
            ),
        );
    }
    let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
    let result = json!({"bundle": path.display().to_string(), "entries": names});
    match verdict {
        None => {
            if json {
                println!(
                    "{}",
                    json!({"schema_version": 1, "ok": true, "result": result})
                );
            } else {
                println!("bundle: {} ({} entries)", path.display(), names.len());
            }
            crate::cli::exit::SUCCESS
        }
        Some((code, message)) => {
            if json {
                let mut error = json!({"code": code, "message": message});
                if code == ErrorCode::Blocked {
                    error["blocked_reason"] =
                        json!(crate::error::BlockedReason::EnvironmentMismatch);
                }
                println!(
                    "{}",
                    json!({"schema_version": 1, "ok": false, "error": error, "result": result})
                );
            } else {
                println!("bundle: {} ({} entries)", path.display(), names.len());
                eprintln!("error: {message}");
            }
            code.exit_code()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    const KEY: &[u8] = b"cluster-key-canary-0123456789abcdef";
    const ENV_CANARY: &str = "env-canary-token-AbCdEf0123456789";
    const HEADER_CANARY: &str = "hdr-canary-AbCdEf0123456789";
    const CONFIG_CANARY: &str = "config-canary-value-ZyXwVu987654";
    const VAULT_CANARY: &str = "vault-canary-contents-QrStUv112233";
    const SSH_CANARY: &str = "ssh-private-key-canary-MnOpQr445566";
    const DB_CANARY: &str = "database-row-canary-HiJkLm778899";

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    struct Fake {
        _dir: tempfile::TempDir,
        home: PathBuf,
        sources: Sources,
    }

    fn fake(doctor: Result<Value, ApiError>) -> Fake {
        use base64::Engine;
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let home = root.join("home").join("tester");
        let state = home.join("state");
        let config_dir = home.join(".config").join("belt");
        for d in [
            &state,
            &config_dir,
            &home.join(".ssh"),
            &state.join("secrets"),
        ] {
            std::fs::create_dir_all(d).unwrap();
        }
        let home_text = home.display().to_string();
        let key_hex = hex(KEY);
        std::fs::write(state.join("cluster.key"), format!("{key_hex}\n")).unwrap();
        std::fs::write(state.join("secrets").join("run-1.vault"), VAULT_CANARY).unwrap();
        std::fs::write(home.join(".ssh").join("id_ed25519"), SSH_CANARY).unwrap();
        let key_b64 = base64::engine::general_purpose::STANDARD.encode(KEY);
        std::fs::write(
            state.join("resident.log"),
            format!(
                "started in {home_text}/work\nSECRET_TOKEN={ENV_CANARY} ok\nkey {key_hex} / {key_b64}\nAuthorization: Bearer {HEADER_CANARY}\npassword: {HEADER_CANARY}b\nretry with Basic {HEADER_CANARY}c\nlast line\n"
            ),
        )
        .unwrap();
        std::fs::write(
            config_dir.join("config.toml"),
            format!(
                "schema_version = 1\n# comment {home_text}\ntoken = \"{CONFIG_CANARY}\"\n\n[[workers]]\nid = \"w1\"\nssh = \"bob@build-1\"\nbinary = \"{home_text}/bin/belt\"\nlabels = [\"gpu\"]\npriority = 5\nservice_mode = \"user\"\n"
            ),
        )
        .unwrap();
        let db = rusqlite::Connection::open(state.join("coordinator.db")).unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE run (id INTEGER PRIMARY KEY, note TEXT);\
             CREATE TABLE \"we\"\"ird\" (x);\
             INSERT INTO run (note) VALUES ('{DB_CANARY}'), ('b');"
        ))
        .unwrap();
        drop(db);
        let env: BTreeMap<String, String> = [
            ("HOME", home_text.clone()),
            ("PATH", format!("{home_text}/.cargo/bin:/usr/bin")),
            ("SECRET_TOKEN", ENV_CANARY.to_owned()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        Fake {
            sources: Sources {
                env,
                doctor,
                state_dir: Some(state.clone()),
                cluster_key_path: Some(state.join("cluster.key")),
                config_path: Some(config_dir.join("config.toml")),
                log_path: Some(state.join("resident.log")),
                kernel_release: Some("1.2.3".into()),
                build: "9.9.9 (test)".into(),
                created_unix: 1_700_000_000,
            },
            home,
            _dir: dir,
        }
    }

    fn healthy_report(home: &Path) -> Value {
        let h = home.display();
        json!({
            "healthy": true,
            "checks": [{
                "host": "parent", "id": "env", "level": "ok",
                "detail": format!("PATH={h}/bin:/usr/bin SECRET_TOKEN={ENV_CANARY} at {h}/x")
            }],
            "api_key": CONFIG_CANARY,
        })
    }

    /// Entries of the archive at `path`: name, mode, uid, gid, user, bytes.
    fn read_archive(path: &Path) -> Vec<(String, u32, u64, u64, String, Vec<u8>)> {
        let file = std::fs::File::open(path).unwrap();
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(file));
        archive
            .entries()
            .unwrap()
            .map(|e| {
                let mut e = e.unwrap();
                let h = e.header().clone();
                let mut bytes = Vec::new();
                e.read_to_end(&mut bytes).unwrap();
                (
                    e.path().unwrap().to_string_lossy().into_owned(),
                    h.mode().unwrap(),
                    h.uid().unwrap(),
                    h.gid().unwrap(),
                    format!(
                        "{}{}",
                        h.username().unwrap().unwrap_or(""),
                        h.groupname().unwrap().unwrap_or("")
                    ),
                    bytes,
                )
            })
            .collect()
    }

    fn forbidden(home: &Path) -> Vec<(String, Vec<u8>)> {
        use base64::Engine;
        let mut out = Vec::new();
        let mut add = |what: &str, raw: &[u8]| {
            for p in redact::secret_patterns(raw) {
                out.push((what.to_owned(), p));
            }
        };
        add("cluster key", KEY);
        add("cluster key hex", hex(KEY).as_bytes());
        add("env", ENV_CANARY.as_bytes());
        add("config", CONFIG_CANARY.as_bytes());
        for (what, raw) in [
            ("vault", VAULT_CANARY),
            ("ssh", SSH_CANARY),
            ("db row", DB_CANARY),
        ] {
            out.push((what.to_owned(), raw.as_bytes().to_vec()));
            out.push((
                format!("{what} b64"),
                base64::engine::general_purpose::STANDARD
                    .encode(raw)
                    .into_bytes(),
            ));
        }
        out.push(("home".into(), home.display().to_string().into_bytes()));
        out.push(("tester".into(), b"tester".to_vec()));
        out.push(("bob".into(), b"bob@".to_vec()));
        out
    }

    fn assert_clean(entries: &[(String, Vec<u8>)], home: &Path) {
        for (name, bytes) in entries {
            for (what, pattern) in forbidden(home) {
                let in_name = name.as_bytes().windows(pattern.len()).any(|w| w == pattern);
                let in_bytes = bytes.windows(pattern.len()).any(|w| w == pattern);
                assert!(!in_name && !in_bytes, "{what} leaked into {name}");
            }
        }
    }

    #[test]
    fn the_bundle_holds_the_allowlist_and_no_secret() {
        let mut f = fake(Ok(json!({})));
        f.sources.doctor = Ok(healthy_report(&f.home));
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out.tar.gz");
        write_archive(&dest, &entries(&f.sources), 1_700_000_000).unwrap();

        assert_eq!(
            std::fs::metadata(&dest).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let archive = read_archive(&dest);
        let names: Vec<&str> = archive.iter().map(|e| e.0.as_str()).collect();
        assert_eq!(
            names,
            [
                "doctor.json",
                "system.json",
                "environment.json",
                "workers.json",
                "config.toml",
                "resident.log.tail",
                "database.json",
                "MANIFEST.txt",
            ]
            .map(|n| format!("{DIR}/{n}"))
        );
        for (name, mode, uid, gid, owner, _) in &archive {
            assert_eq!(
                (*mode, *uid, *gid, owner.as_str()),
                (0o600, 0, 0, ""),
                "{name}"
            );
        }
        assert_clean(
            &archive
                .iter()
                .map(|e| (e.0.clone(), e.5.clone()))
                .collect::<Vec<_>>(),
            &f.home,
        );
        let text = |n: &str| {
            let e = archive.iter().find(|e| e.0.ends_with(n)).unwrap();
            String::from_utf8(e.5.clone()).unwrap()
        };
        let log = text("resident.log.tail");
        assert!(log.contains("started in ~/work") && log.contains("SECRET_TOKEN=***"));
        assert!(log.contains("last line"));
        assert!(log.contains("Authorization: ***") && log.contains("password: ***"));
        assert!(!log.contains(HEADER_CANARY), "{log}");
        let report: Value = serde_json::from_str(&text("doctor.json")).unwrap();
        assert_eq!(report["api_key"], "***");
        assert!(report["checks"][0]["detail"]
            .as_str()
            .unwrap()
            .contains("PATH=~/bin:/usr/bin SECRET_TOKEN=*** at ~/x"));
        let workers: Value = serde_json::from_str(&text("workers.json")).unwrap();
        assert_eq!(
            workers,
            json!([{
                "id": "w1", "ssh": "build-1", "binary": "~/bin/belt",
                "labels": ["gpu"], "priority": 5, "service_mode": "user"
            }])
        );
        let config = text("config.toml");
        assert!(config.contains("token = \"***\"") && !config.contains("comment"));
        let db: Value = serde_json::from_str(&text("database.json")).unwrap();
        assert_eq!(db["present"], true);
        assert_eq!(
            db["tables"],
            json!([{"name": "run", "rows": 2}, {"name": "we\"ird", "rows": 0}])
        );
        let env: Value = serde_json::from_str(&text("environment.json")).unwrap();
        assert_eq!(env["names"], json!(["HOME", "PATH", "SECRET_TOKEN"]));
        assert_eq!(env["path"], json!(["~/.cargo/bin", "/usr/bin"]));
        let system: Value = serde_json::from_str(&text("system.json")).unwrap();
        assert_eq!(system["belt"], "9.9.9 (test)");
        assert_eq!(system["kernel_release"], "1.2.3");
        assert!(text("MANIFEST.txt").contains("cluster key"));
        // no other entry: nothing of the vault, the key or ssh
        assert!(!names
            .iter()
            .any(|n| n.contains("cluster.key") || n.contains("vault") || n.contains("ssh")));
    }

    #[test]
    fn a_failed_doctor_still_gives_a_bundle_with_the_error() {
        let mut f = fake(Ok(json!({})));
        let h = f.home.display().to_string();
        f.sources.doctor = Err(ApiError::new(
            ErrorCode::NotFound,
            format!("no coordinator under {h}; SECRET_TOKEN={ENV_CANARY}"),
        ));
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out.tar.gz");
        write_archive(&dest, &entries(&f.sources), 0).unwrap();
        let archive = read_archive(&dest);
        let doctor = archive
            .iter()
            .find(|e| e.0.ends_with("doctor.json"))
            .unwrap();
        let value: Value = serde_json::from_slice(&doctor.5).unwrap();
        assert_eq!(value["ok"], false);
        assert_eq!(
            value["error"]["message"],
            "no coordinator under ~; SECRET_TOKEN=***"
        );
        assert_clean(
            &archive
                .iter()
                .map(|e| (e.0.clone(), e.5.clone()))
                .collect::<Vec<_>>(),
            &f.home,
        );
    }

    #[test]
    fn missing_parts_are_noted_not_fatal() {
        let sources = Sources {
            env: BTreeMap::new(),
            doctor: Ok(json!({"healthy": true})),
            state_dir: None,
            cluster_key_path: Some(PathBuf::from("/nonexistent/cluster.key")),
            config_path: None,
            log_path: None,
            kernel_release: None,
            build: "b".into(),
            created_unix: 0,
        };
        let names: Vec<String> = entries(&sources).into_iter().map(|e| e.name).collect();
        assert_eq!(
            names,
            [
                "doctor.json",
                "system.json",
                "environment.json",
                "MANIFEST.txt"
            ]
            .map(|n| format!("{DIR}/{n}"))
        );
        let manifest = String::from_utf8(entries(&sources).pop().unwrap().bytes).unwrap();
        assert!(manifest.contains("config.toml: not present"));
        assert!(manifest.contains("no log") && manifest.contains("no state directory"));
    }

    #[test]
    fn an_unparsable_config_is_left_out_and_a_missing_database_is_reported() {
        let mut f = fake(Ok(json!({})));
        let config = f.sources.config_path.clone().unwrap();
        std::fs::write(&config, format!("token = = {CONFIG_CANARY}")).unwrap();
        let state = f.sources.state_dir.clone().unwrap();
        std::fs::remove_file(state.join("coordinator.db")).unwrap();
        let all = entries(&f.sources);
        assert!(!all.iter().any(|e| e.name.ends_with("config.toml")));
        let manifest = String::from_utf8(all.last().unwrap().bytes.clone()).unwrap();
        assert!(manifest.contains("it does not parse"));
        let db = all
            .iter()
            .find(|e| e.name.ends_with("database.json"))
            .unwrap();
        assert!(String::from_utf8_lossy(&db.bytes).contains("\"present\": false"));
        assert!(!all
            .iter()
            .any(|e| String::from_utf8_lossy(&e.bytes).contains(CONFIG_CANARY)));
        f.sources.state_dir = Some(state.clone());
        std::fs::write(state.join("coordinator.db"), b"not a database at all").unwrap();
        let all = entries(&f.sources);
        let db = all
            .iter()
            .find(|e| e.name.ends_with("database.json"))
            .unwrap();
        assert!(String::from_utf8_lossy(&db.bytes).contains("\"error\""));
    }

    #[test]
    fn only_the_end_of_a_long_log_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("l.log");
        let long: String = (0..(LOG_TAIL_BYTES as usize / 4))
            .map(|i| format!("{i:05}\n"))
            .collect();
        std::fs::write(&log, &long).unwrap();
        let tail = read_tail(&log).unwrap();
        let lines: Vec<&str> = tail.lines().collect();
        assert_eq!(lines.len(), LOG_TAIL_LINES);
        assert_eq!(
            *lines.last().unwrap(),
            format!("{:05}", LOG_TAIL_BYTES / 4 - 1)
        );
        std::fs::write(&log, "a\nb\n").unwrap();
        assert_eq!(read_tail(&log).unwrap(), "a\nb");
        std::fs::write(&log, "").unwrap();
        assert_eq!(read_tail(&log).unwrap(), "");
        assert!(read_tail(&dir.path().join("none")).is_none());
        // cut mid-line with a single line: nothing left to show
        std::fs::write(&log, "x".repeat(LOG_TAIL_BYTES as usize + 10)).unwrap();
        assert_eq!(read_tail(&log).unwrap(), "");
    }

    #[test]
    fn an_existing_path_is_never_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out.tar.gz");
        std::fs::write(&dest, "mine").unwrap();
        let err = write_archive(&dest, &[], 0).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read_to_string(&dest).unwrap(), "mine");
        let link = dir.path().join("link");
        std::os::unix::fs::symlink("nowhere", &link).unwrap();
        assert!(write_archive(&link, &[], 0).is_err());
        // nothing is left behind
        let left: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert_eq!(left.len(), 2);
        // a missing directory is an error, not a panic
        assert!(write_archive(&dir.path().join("no/dir.tar.gz"), &[], 0).is_err());
    }

    #[test]
    fn a_relative_destination_is_made_in_the_current_directory_name_space() {
        // only the parent computation: an empty parent means "."
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("rel.tar.gz");
        write_archive(&dest, &[], 0).unwrap();
        assert!(read_archive(&dest).is_empty());
    }

    #[test]
    fn workers_without_a_list_are_empty() {
        let table: toml::Table = "schema_version = 1\n".parse().unwrap();
        assert_eq!(worker_list(&table), json!([]));
        let table: toml::Table = "workers = [1]\n".parse().unwrap();
        assert_eq!(worker_list(&table), json!([]));
    }
}
