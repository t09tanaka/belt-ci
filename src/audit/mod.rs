//! The append-only audit log (`[audit]`, `audit.jsonl`).
//!
//! Disabled unless the user config says `[audit] enabled = true`. Records
//! come from three places:
//!
//! - the resident, which follows the coordinator's event journal
//!   ([`follow`]): runs and attempts;
//! - the administrative commands, after they end (`init`, `upgrade`,
//!   `workers add|forget|upgrade`, `group rotate-key`): [`after_command`];
//! - `belt ci`, when it reports earlier runs instead of running: [`reused`].
//!
//! A record is built from an allowlisted struct ([`record::Record`]) and
//! never holds a secret value, a run's spec, argv or environment. A failed
//! audit write never fails what it records: it is a warning on stderr (the
//! resident's log, for the resident).

pub mod export;
pub mod follow;
pub mod mapping;
pub mod record;
pub mod rotation;
pub mod settings;
pub mod writer;

use mapping::Origin;
use record::Record;
use settings::Settings;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

/// Set when this process handed the command to another one (an upgrade
/// delegated to another build), which writes the record itself.
static DELEGATED: AtomicBool = AtomicBool::new(false);

/// This process ran its command in another one: no record here.
pub fn delegated() {
    DELEGATED.store(true, Ordering::Relaxed);
}

pub(crate) fn process_env() -> BTreeMap<String, String> {
    std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect()
}

fn warn(message: &str) {
    eprintln!("warning: audit log: {message}");
}

/// This process's user and host, with `cluster_id`.
pub fn origin(cluster_id: Option<String>) -> Origin {
    Origin {
        os_user: crate::platform::current_username().ok(),
        host: crate::platform::hostname().ok(),
        cluster_id,
    }
}

/// `[audit]` of the user config `env` points at, resolved against the
/// coordinator state directory.
pub fn load(env: &BTreeMap<String, String>, state_dir: Option<&Path>) -> Result<Settings, String> {
    let path = crate::config::paths::user_config_path(env).map_err(|e| e.to_string())?;
    let audit = match std::fs::read_to_string(&path) {
        Ok(text) => {
            crate::config::parse::parse_user(&path.display().to_string(), &text)
                .map_err(|e| e.to_string())?
                .audit
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    settings::resolve(audit.as_ref(), state_dir)
}

/// Append the record `make` builds, in a CLI process, when the log is
/// enabled; a failure is a warning. Not initialized (no `spec`), only an
/// absolute `[audit] path` is written.
fn append_here(
    spec: Option<&crate::service::bootstrap::Spec>,
    make: impl FnOnce(&Origin) -> Record,
) {
    let settings = match load(&process_env(), spec.map(|s| s.state_dir.as_path())) {
        Ok(s) if s.enabled => s,
        Ok(_) => return,
        Err(e) if spec.is_some() => return warn(&e),
        Err(_) => return,
    };
    let cluster = spec.and_then(|s| s.expected_cluster.as_ref().map(ToString::to_string));
    let record = make(&origin(cluster));
    if let Err(e) = writer::append(&settings, &record.line()) {
        warn(&format!("{}: {e}", settings.path.display()));
    }
}

/// After a command of the CLI ended with `exit_code`: the record of an
/// administrative one.
/// `event` is [`mapping::admin_event`] of the command.
pub fn after_command(event: Option<&'static str>, exit_code: i32) {
    let Some(event) = event else {
        return;
    };
    if DELEGATED.load(Ordering::Relaxed) {
        return;
    }
    let spec = crate::service::context::runtime_spec(&process_env()).ok();
    let at = crate::platform::clock::wall_ms();
    append_here(spec.as_ref(), |origin| {
        mapping::admin_record(event, exit_code, at, origin)
    });
}

/// `belt ci` reported earlier runs instead of running: `count` reuses (a
/// whole run counts 1, each reused unit of a plan 1) of the runs
/// `reused_from`. Counted for `belt metrics` whether or not the audit log
/// is enabled.
pub fn reused(spec: &crate::service::bootstrap::Spec, reused_from: &[String], count: u64) {
    if count == 0 {
        return;
    }
    if let Err(e) = crate::service::reuse_counter::record(&spec.state_dir, count) {
        eprintln!("warning: the reuse counter: {e}");
    }
    let at = crate::platform::clock::wall_ms();
    append_here(Some(spec), |origin| {
        mapping::reuse_record(reused_from, at, origin)
    });
}
