//! Worker display names on this machine: reading them for commands and
//! output, and `workers rename`, which changes only the user configuration.
//!
//! The worker id stays as it is everywhere it is stored (the coordinator
//! database, the cost history, identity tombstones, the worker's own state),
//! so a rename keeps every learned timing and every attempt, and nothing has
//! to be restarted or registered again.

use crate::config::worker_names::WorkerNames;
use crate::error::{ApiError, ErrorCode};
use serde::Serialize;
use std::collections::BTreeMap;

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError::new(ErrorCode::InvalidInput, message)
}

/// The local worker's id as `belt init` recorded it, read without checking
/// the rest of the binding: it is only used to name the worker. `None`
/// before `belt init` or when the record cannot be read.
pub fn local_worker_id(env: &BTreeMap<String, String>) -> Option<String> {
    recorded(env).map(|r| r.worker_id.to_string())
}

#[derive(serde::Deserialize)]
struct Recorded {
    worker_id: crate::ids::WorkerId,
    state_dir: std::path::PathBuf,
}

/// What `belt init` recorded, read the same way as [`local_worker_id`].
fn recorded(env: &BTreeMap<String, String>) -> Option<Recorded> {
    let input = crate::config::paths::user_config_path(env)
        .ok()?
        .parent()?
        .join("coordinator.json");
    serde_json::from_slice(&std::fs::read(input).ok()?).ok()
}

/// Whether this member's coordinator has recorded a worker whose id is
/// `id`: an identity, or the contact of a member (both of which
/// `workers forget` acts on). One that is no longer in the configuration
/// still has its history under that id. `Some(false)` before `belt init` and
/// for a name that is not an id; `None` when the record cannot be read.
pub fn coordinator_knows(env: &BTreeMap<String, String>, id: &str) -> Option<bool> {
    let (Some(recorded), Ok(worker)) = (recorded(env), crate::ids::WorkerId::parse(id)) else {
        return Some(false);
    };
    let identity = crate::storage::CoordinatorStore::open_read_only(&recorded.state_dir)
        .and_then(|store| store.worker_identity(&worker))
        .ok()?;
    let contact = crate::coordinator::member_contact::read(&recorded.state_dir, &worker).ok()?;
    Some(identity.is_some() || contact.is_some())
}

/// Ids generated for workers `workers add` has not registered yet, by
/// display name, in the coordinator state directory. An entry is written
/// before the first remote step and removed when a worker with its id is
/// registered; `workers add` with the same name and destination again (after
/// a failed install) sends the same id, which the host may already have. At
/// most one entry per name (another destination replaces it), none older
/// than [`RESERVATION_DAYS`] and at most [`RESERVATION_LIMIT`] (the oldest
/// go first when one is written).
const RESERVATIONS: &str = "worker-id-reservations.json";
const RESERVATION_DAYS: u64 = 30;
const RESERVATION_LIMIT: usize = 32;

#[derive(serde::Serialize, serde::Deserialize, Clone, PartialEq, Eq, Debug)]
struct Reservation {
    id: crate::ids::WorkerId,
    ssh: String,
    #[serde(default)]
    at_ms: u64,
}

type Reservations = BTreeMap<String, Reservation>;

fn reservations(state_dir: &std::path::Path) -> Reservations {
    std::fs::read(state_dir.join(RESERVATIONS))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn save_reservations(state_dir: &std::path::Path, all: &Reservations) -> std::io::Result<()> {
    let path = state_dir.join(RESERVATIONS);
    if all.is_empty() {
        return match std::fs::remove_file(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        };
    }
    let mut temporary = crate::platform::owned_temp::file_in(state_dir)?;
    std::io::Write::write_all(&mut temporary, &serde_json::to_vec(all)?)?;
    temporary.as_file().sync_all()?;
    temporary.persist(&path).map_err(|e| e.error)?;
    Ok(())
}

/// The reservations still kept at `now_ms`: none older than
/// [`RESERVATION_DAYS`], the newest [`RESERVATION_LIMIT`].
fn kept(mut all: Reservations, now_ms: u64) -> Reservations {
    let oldest = now_ms.saturating_sub(RESERVATION_DAYS * 24 * 3600 * 1000);
    all.retain(|_, r| r.at_ms >= oldest);
    while all.len() > RESERVATION_LIMIT {
        let first = all
            .iter()
            .min_by_key(|(_, r)| r.at_ms)
            .map(|(name, _)| name.clone())
            .expect("not empty");
        all.remove(&first);
    }
    all
}

/// The id reserved for the new worker `name` at `ssh`, else a fresh one. A
/// reserved id that is `taken` (registered or recorded since) is not used.
pub fn reserved_id(
    state_dir: &std::path::Path,
    name: &str,
    ssh: &str,
    taken: impl FnOnce(&crate::ids::WorkerId) -> bool,
) -> crate::ids::WorkerId {
    reservations(state_dir)
        .remove(name)
        .filter(|r| r.ssh == ssh)
        .map(|r| r.id)
        .filter(|id| !taken(id))
        .unwrap_or_else(crate::ids::WorkerId::generate)
}

/// Keep `id` for the new worker `name` at `ssh` until it is registered.
pub fn reserve(
    state_dir: &std::path::Path,
    name: &str,
    ssh: &str,
    id: &crate::ids::WorkerId,
) -> Result<(), ApiError> {
    let now = crate::platform::wall_ms();
    let mut all = reservations(state_dir);
    all.insert(
        name.into(),
        Reservation {
            id: id.clone(),
            ssh: ssh.into(),
            at_ms: now,
        },
    );
    save_reservations(state_dir, &kept(all, now)).map_err(|e| {
        ApiError::new(
            ErrorCode::Internal,
            format!("the id of the new worker could not be recorded: {e}"),
        )
    })
}

/// A worker with the id `id` is registered: a reservation of that id is
/// done. A failure leaves the entry, which is not used again (the id is
/// registered) and is replaced or expires.
pub fn release(state_dir: &std::path::Path, id: &crate::ids::WorkerId) {
    let mut all = reservations(state_dir);
    let before = all.len();
    all.retain(|_, r| &r.id != id);
    if all.len() != before {
        let _ = save_reservations(state_dir, &all);
    }
}

/// The id `workers forget <name>` acts on. A configured id is itself; a
/// display name is its worker's id, unless the coordinator also knows `name`
/// as the id of a worker (one dropped from the configuration, which forget
/// is for): forgetting is not undone, so that is refused, never guessed.
pub fn forget_target(
    names: &WorkerNames,
    name: &str,
    known_id: impl FnOnce(&str) -> bool,
) -> Result<String, ApiError> {
    let id = names.canonical(name);
    if id != name && known_id(name) {
        return Err(ApiError::new(
            ErrorCode::Conflict,
            format!(
                "{name:?} is the display name of worker {id} and also the id of a worker the coordinator knows; nothing was forgotten. Rename worker {id} (belt workers rename {name} <other>) and run workers forget {name} again"
            ),
        ));
    }
    Ok(id.to_string())
}

/// The user configuration of `env`, resolved on its own (no project).
fn resolved(
    path: &std::path::Path,
    text: &str,
) -> Result<crate::config::resolve::ResolvedConfig, ApiError> {
    let user = crate::config::parse::parse_user(&path.to_string_lossy(), text)
        .map_err(|e| invalid(e.to_string()))?;
    let loaded = crate::config::resolve::Loaded {
        path: path.to_string_lossy().into_owned(),
        value: user,
    };
    crate::config::resolve::resolve(&crate::config::resolve::Inputs {
        overlay: &crate::config::Overlay::default(),
        project: None,
        legacy: None,
        user: Some(&loaded),
    })
    .map_err(|e| invalid(e.to_string()))
}

/// The names of the local worker and of every registered worker. Empty when
/// the configuration cannot be read: names then are ids, and the command
/// itself reports what is wrong with the configuration.
pub fn load(env: &BTreeMap<String, String>) -> WorkerNames {
    super::read_user_config(env)
        .and_then(|(path, text)| resolved(&path, &text))
        .map(|config| config.worker_names(local_worker_id(env).as_deref()))
        .unwrap_or_default()
}

/// [`load`] with the environment of this process.
pub fn load_from_process() -> WorkerNames {
    let env = std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect();
    load(&env)
}

/// `placement` with each member shown by its display name, for the text of
/// `ci plan --placement` (`--json` keeps the ids).
pub fn shown_placement(
    placement: &crate::ci::placement::Placement,
    names: &WorkerNames,
) -> crate::ci::placement::Placement {
    let mut shown = placement.clone();
    for member in &mut shown.members {
        member.name = names.label(&member.name).to_string();
    }
    for verdict in shown.tasks.iter_mut().flat_map(|t| t.verdicts.iter_mut()) {
        verdict.member = names.label(&verdict.member).to_string();
    }
    shown
}

/// An event payload with its `worker` shown by its display name, for a
/// notice printed from it.
pub fn shown_worker(payload: &serde_json::Value, names: &WorkerNames) -> serde_json::Value {
    let mut shown = payload.clone();
    if let Some(id) = payload.get("worker").and_then(|w| w.as_str()) {
        shown["worker"] = names.label(id).into();
    }
    shown
}

/// What `workers rename` did.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct RenameResult {
    /// The worker's id, unchanged.
    pub id: String,
    /// What it was shown as before: its display name, else its id.
    pub previous_name: String,
    /// What it is shown as now; `null`: the alias was removed and the id is
    /// shown.
    pub display_name: Option<String>,
    /// The parent's own worker (`[coordinator] local_worker_display_name`).
    pub local: bool,
    /// The configuration was changed (false: it already said this).
    pub changed: bool,
}

/// Set (or, with `value` `None`, remove) `key` in `table`.
fn set_key(table: &mut dyn toml_edit::TableLike, key: &str, value: Option<&str>) {
    match value {
        Some(v) => {
            table.insert(key, toml_edit::value(v));
        }
        None => {
            table.remove(key);
        }
    }
}

/// The configuration text with the display name of `plan` written, every
/// other byte kept. `None`: the file has a shape this does not edit.
fn edited(text: &str, plan: &crate::config::worker_names::Rename) -> Option<String> {
    let mut doc: toml_edit::DocumentMut = text.parse().ok()?;
    let value = plan.display_name.as_deref();
    if plan.local {
        let coordinator = doc
            .entry("coordinator")
            .or_insert_with(toml_edit::table)
            .as_table_like_mut()?;
        set_key(coordinator, "local_worker_display_name", value);
    } else {
        let worker = doc
            .get_mut("workers")?
            .as_array_of_tables_mut()?
            .iter_mut()
            .find(|w| w.get("id").and_then(|id| id.as_str()) == Some(plan.id.as_str()))?;
        set_key(worker, "display_name", value);
    }
    Some(doc.to_string())
}

/// `workers rename <target> <new_name>`: give the worker `target` names (by
/// id or display name) the display name `new_name`. Only the user
/// configuration changes, atomically; the id and everything recorded under
/// it stay. A new name equal to the id removes the alias.
pub fn rename(
    env: &BTreeMap<String, String>,
    target: &str,
    new_name: &str,
) -> Result<RenameResult, ApiError> {
    let (path, text) = super::read_user_config(env)?;
    let config = resolved(&path, &text)?;
    let names = config.worker_names(local_worker_id(env).as_deref());
    if names.resolve(target).is_none() {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            format!("no worker is named {target:?}"),
        ));
    }
    let plan = names.rename(target, new_name).map_err(invalid)?;
    // A worker the coordinator still knows by this id (one dropped from the
    // configuration) would be named twice, and `workers forget` could not
    // tell them apart.
    if plan.display_name.is_some() && coordinator_knows(env, new_name) == Some(true) {
        return Err(invalid(format!(
            "{new_name:?} is the id of a worker this coordinator has recorded; choose another name"
        )));
    }
    let result = RenameResult {
        id: plan.id.clone(),
        previous_name: plan.previous_name.clone(),
        display_name: plan.display_name.clone(),
        local: plan.local,
        changed: plan.changed,
    };
    if !plan.changed {
        return Ok(result);
    }
    let by_hand = || {
        invalid(format!(
            "the configuration {} could not be edited in place; set the display name by hand",
            path.display()
        ))
    };
    let out = edited(&text, &plan).ok_or_else(by_hand)?;
    // Nothing but the one display name may differ from what was read.
    let parse = |t: &str| crate::config::parse::parse_user(&path.to_string_lossy(), t).ok();
    let mut expected = parse(&text).ok_or_else(by_hand)?;
    if plan.local {
        expected
            .coordinator
            .get_or_insert_with(Default::default)
            .local_worker_display_name = plan.display_name.clone();
    } else {
        for w in expected.workers.iter_mut().filter(|w| w.id == plan.id) {
            w.display_name = plan.display_name.clone();
        }
    }
    if parse(&out) != Some(expected) {
        return Err(by_hand());
    }
    super::write_config(&path, &out)?;
    Ok(result)
}

/// `[coordinator] local_worker_display_name` as the user configuration says
/// it; `None` when it is unset or the configuration cannot be read.
pub fn local_display_name(env: &BTreeMap<String, String>) -> Option<String> {
    let (path, text) = super::read_user_config(env).ok()?;
    crate::config::parse::parse_user(&path.to_string_lossy(), &text)
        .ok()?
        .coordinator?
        .local_worker_display_name
}

/// Whether `belt init` may name the local worker `name`: a valid display
/// name that no registered worker has as its id or display name. Nothing is
/// written.
pub fn check_local_display_name(
    env: &BTreeMap<String, String>,
    name: &str,
) -> Result<(), ApiError> {
    let (path, text) = super::read_user_config(env)?;
    resolved(&path, &text)?
        .worker_names(None)
        .claim("", Some(name))
        .map_err(|e| invalid(format!("{e} (belt init --name <name>)")))
}

/// Write `name` as `[coordinator] local_worker_display_name`, keeping every
/// other byte, after [`check_local_display_name`].
pub fn record_local_display_name(
    env: &BTreeMap<String, String>,
    name: &str,
) -> Result<(), ApiError> {
    check_local_display_name(env, name)?;
    let (path, text) = super::read_user_config(env)?;
    let plan = crate::config::worker_names::Rename {
        id: String::new(),
        local: true,
        previous_name: String::new(),
        display_name: Some(name.into()),
        changed: true,
    };
    let by_hand = || {
        invalid(format!(
            "the configuration {} could not be edited in place; set local_worker_display_name by hand",
            path.display()
        ))
    };
    let out = edited(&text, &plan).ok_or_else(by_hand)?;
    // Nothing but the one display name may differ from what was read.
    let parse = |t: &str| crate::config::parse::parse_user(&path.to_string_lossy(), t).ok();
    let mut expected = parse(&text).ok_or_else(by_hand)?;
    expected
        .coordinator
        .get_or_insert_with(Default::default)
        .local_worker_display_name = Some(name.into());
    if parse(&out) != Some(expected) {
        return Err(by_hand());
    }
    super::write_config(&path, &out)
}

/// The line `workers rename` prints.
pub fn describe_rename(r: &RenameResult) -> String {
    let now = r.display_name.as_deref().unwrap_or(&r.id);
    if r.changed {
        format!("renamed worker {} -> {now} (id: {})", r.previous_name, r.id)
    } else {
        format!("worker {} is already named {now}; nothing changed", r.id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_in(dir: &std::path::Path) -> BTreeMap<String, String> {
        [
            (
                "XDG_CONFIG_HOME".to_string(),
                dir.join("config").display().to_string(),
            ),
            ("HOME".to_string(), dir.display().to_string()),
        ]
        .into()
    }

    fn config_file(env: &BTreeMap<String, String>) -> std::path::PathBuf {
        crate::config::paths::user_config_path(env).unwrap()
    }

    fn write(env: &BTreeMap<String, String>, text: &str) {
        let path = config_file(env);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn read(env: &BTreeMap<String, String>) -> String {
        std::fs::read_to_string(config_file(env)).unwrap()
    }

    fn init_local(env: &BTreeMap<String, String>, id: &str) {
        let path = config_file(env).parent().unwrap().join("coordinator.json");
        let state = path.parent().unwrap().join("state");
        let text = serde_json::json!({"worker_id": id, "state_dir": state});
        std::fs::write(path, text.to_string()).unwrap();
    }

    const TWO: &str = "# my workers\nschema_version = 1\n\n[[workers]]\n# the first\nid = \"worker-a\"\nssh = \"a\" # trailing\n\n[[workers]]\nid = \"worker-b\"\nssh = \"b\"\n";

    #[test]
    fn a_remote_worker_is_renamed_keeping_every_other_byte() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let env = env_in(dir.path());
        write(&env, TWO);
        let r = rename(&env, "worker-b", "mini-1").unwrap();
        assert_eq!(
            r,
            RenameResult {
                id: "worker-b".into(),
                previous_name: "worker-b".into(),
                display_name: Some("mini-1".into()),
                local: false,
                changed: true,
            }
        );
        assert_eq!(
            describe_rename(&r),
            "renamed worker worker-b -> mini-1 (id: worker-b)"
        );
        assert_eq!(read(&env), format!("{TWO}display_name = \"mini-1\"\n"));
        // By its display name, to another one, then back to the id.
        rename(&env, "mini-1", "mini-2").unwrap();
        assert_eq!(read(&env), format!("{TWO}display_name = \"mini-2\"\n"));
        assert_eq!(load(&env).canonical("mini-2"), "worker-b");
        let cleared = rename(&env, "mini-2", "worker-b").unwrap();
        assert_eq!(cleared.display_name, None);
        assert_eq!(
            describe_rename(&cleared),
            "renamed worker mini-2 -> worker-b (id: worker-b)"
        );
        assert_eq!(read(&env), TWO);
    }

    #[test]
    fn the_local_worker_is_renamed_in_the_coordinator_table() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let env = env_in(dir.path());
        write(&env, TWO);
        init_local(&env, "mac");
        assert_eq!(local_worker_id(&env).as_deref(), Some("mac"));
        let r = rename(&env, "mac", "studio-1").unwrap();
        assert!(r.local);
        let text = read(&env);
        assert!(
            text.contains("[coordinator]\nlocal_worker_display_name = \"studio-1\"\n"),
            "{text}"
        );
        assert_eq!(load(&env).label("mac"), "studio-1");
        // An existing table keeps its other keys.
        rename(&env, "studio-1", "studio-2").unwrap();
        let text = read(&env);
        assert!(
            text.contains("local_worker_display_name = \"studio-2\"\n"),
            "{text}"
        );
        assert!(!text.contains("studio-1"), "{text}");
    }

    #[test]
    fn the_same_name_changes_nothing() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let env = env_in(dir.path());
        write(&env, TWO);
        let r = rename(&env, "worker-a", "worker-a").unwrap();
        assert!(!r.changed);
        assert_eq!(
            describe_rename(&r),
            "worker worker-a is already named worker-a; nothing changed"
        );
        assert_eq!(read(&env), TWO);
    }

    #[test]
    fn unknown_taken_and_invalid_names_are_refused_without_a_change() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let env = env_in(dir.path());
        write(&env, TWO);
        init_local(&env, "mac");
        let error = rename(&env, "nobody", "x").unwrap_err();
        assert_eq!(error.code, ErrorCode::NotFound);
        for (target, name) in [
            ("worker-a", "worker-b"),
            ("worker-a", "mac"),
            ("worker-a", "a b"),
        ] {
            let error = rename(&env, target, name).unwrap_err();
            assert_eq!(error.code, ErrorCode::InvalidInput, "{name}");
        }
        assert_eq!(read(&env), TWO);
    }

    #[test]
    fn an_inline_workers_array_is_left_to_the_user() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let env = env_in(dir.path());
        let inline = "schema_version = 1\nworkers = [{ id = \"worker-a\", ssh = \"a\" }]\n";
        write(&env, inline);
        let error = rename(&env, "worker-a", "mini-1").unwrap_err();
        assert!(error.message.contains("by hand"), "{}", error.message);
        assert_eq!(read(&env), inline);
    }

    #[test]
    fn without_a_readable_configuration_names_are_ids() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let env = env_in(dir.path());
        write(&env, "schema_version = 1\nunknown = 1\n");
        assert_eq!(load(&env), WorkerNames::default());
        assert_eq!(local_worker_id(&env), None);
    }

    #[test]
    fn forget_takes_a_display_name_unless_the_coordinator_knows_it_as_an_id() {
        let names = WorkerNames::new(vec![crate::config::worker_names::Named {
            id: Some("colab-2".into()),
            display_name: Some("colab-1".into()),
            local: false,
        }]);
        assert_eq!(
            forget_target(&names, "colab-2", |_| true).unwrap(),
            "colab-2"
        );
        assert_eq!(forget_target(&names, "gone", |_| true).unwrap(), "gone");
        assert_eq!(
            forget_target(&names, "colab-1", |_| false).unwrap(),
            "colab-2"
        );
        let error = forget_target(&names, "colab-1", |n| n == "colab-1").unwrap_err();
        assert_eq!(error.code, ErrorCode::Conflict);
        assert!(
            error.message.contains("nothing was forgotten"),
            "{}",
            error.message
        );
    }

    #[test]
    fn a_name_the_coordinator_knows_as_an_id_is_refused() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let env = env_in(dir.path());
        write(&env, TWO);
        init_local(&env, "mac");
        // No database yet: not known either way.
        assert_eq!(coordinator_knows(&env, "colab-1"), None);
        let state = config_file(&env).parent().unwrap().join("state");
        let store = crate::storage::CoordinatorStore::open(&state, 1).unwrap();
        let worker = crate::ids::WorkerId::parse("colab-1").unwrap();
        let boot = crate::ids::WorkerBootId::parse("boot-1").unwrap();
        store.admit_worker_identity(&worker, &boot, 1).unwrap();
        drop(store);
        assert_eq!(coordinator_knows(&env, "colab-1"), Some(true));
        assert_eq!(coordinator_knows(&env, "colab-2"), Some(false));
        assert_eq!(coordinator_knows(&env, "a b"), Some(false));
        // A member known only by its contact counts too.
        let member = crate::ids::WorkerId::parse("member-1").unwrap();
        let contact = crate::coordinator::member_contact::Contact {
            fingerprint: "f".into(),
            at_ms: 1,
            open: false,
        };
        crate::coordinator::member_contact::write(&state, &member, &contact).unwrap();
        assert_eq!(coordinator_knows(&env, "member-1"), Some(true));
        let error = rename(&env, "worker-a", "colab-1").unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidInput);
        assert!(error.message.contains("has recorded"), "{}", error.message);
        assert_eq!(read(&env), TWO);
    }

    #[test]
    fn placement_text_and_delivery_notices_show_display_names() {
        use crate::ci::placement::{
            Answer, Member, MemberState, Placement, TaskPlacement, Verdict,
        };
        let names = WorkerNames::new(vec![crate::config::worker_names::Named {
            id: Some("worker-a".into()),
            display_name: Some("mini-1".into()),
            local: false,
        }]);
        let placement = Placement {
            schema_version: 1,
            members: vec![
                Member {
                    name: "worker-a".into(),
                    state: MemberState::Offline,
                },
                Member {
                    name: "worker-b".into(),
                    state: MemberState::Measured,
                },
            ],
            tasks: vec![TaskPlacement {
                task: "test".into(),
                refused: None,
                verdicts: vec![Verdict {
                    member: "worker-a".into(),
                    answer: Answer::Accepts,
                }],
            }],
        };
        let shown = shown_placement(&placement, &names);
        assert_eq!(shown.members[0].name, "mini-1");
        assert_eq!(shown.members[1].name, "worker-b");
        assert_eq!(shown.tasks[0].verdicts[0].member, "mini-1");
        assert_eq!(placement.members[0].name, "worker-a");
        let payload = serde_json::json!({"worker": "worker-a", "failures": 3});
        assert_eq!(
            shown_worker(&payload, &names),
            serde_json::json!({"worker": "mini-1", "failures": 3})
        );
        let without = serde_json::json!({"failures": 3});
        assert_eq!(shown_worker(&without, &names), without);
    }

    #[test]
    fn init_records_the_local_display_name_keeping_every_other_byte() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let env = env_in(dir.path());
        assert_eq!(local_display_name(&env), None);
        // No configuration yet: one is made.
        record_local_display_name(&env, "studio").unwrap();
        assert_eq!(local_display_name(&env).as_deref(), Some("studio"));
        let text = "# mine\nschema_version = 1\n[coordinator]\nlocal_worker_priority = 3 # keep\n\n[[workers]]\nid = \"wrk_a\"\ndisplay_name = \"mini-1\"\nssh = \"u@h\"\n";
        write(&env, text);
        record_local_display_name(&env, "studio-2").unwrap();
        assert_eq!(
            read(&env),
            text.replace(
                "local_worker_priority = 3 # keep\n",
                "local_worker_priority = 3 # keep\nlocal_worker_display_name = \"studio-2\"\n"
            )
        );
        // Another worker's name, or a generated id's form, is refused unwritten.
        let before = read(&env);
        for (name, said) in [
            (
                "mini-1",
                "\"mini-1\" is already the name of worker mini-1 (wrk_a)",
            ),
            (
                "wrk_a",
                "\"wrk_a\" is already the name of worker mini-1 (wrk_a)",
            ),
        ] {
            let error = record_local_display_name(&env, name).unwrap_err();
            assert!(error.message.starts_with(said), "{error:?}");
            assert!(error.message.ends_with("(belt init --name <name>)"));
        }
        let generated = crate::ids::WorkerId::generate();
        assert!(record_local_display_name(&env, generated.as_str()).is_err());
        assert_eq!(read(&env), before);
        // An inline table is edited in place too.
        write(
            &env,
            "schema_version = 1\ncoordinator = { local_worker_priority = 3 }\n",
        );
        record_local_display_name(&env, "studio").unwrap();
        assert_eq!(
            read(&env),
            "schema_version = 1\ncoordinator = { local_worker_priority = 3 , local_worker_display_name = \"studio\" }\n"
        );
        // A configuration that is no valid TOML is not touched.
        write(&env, "schema_version = 1\n[coordinator\n");
        assert!(record_local_display_name(&env, "studio").is_err());
        assert_eq!(read(&env), "schema_version = 1\n[coordinator\n");
    }

    fn reserved(dir: &std::path::Path) -> Reservations {
        reservations(dir)
    }

    #[test]
    fn reservations_are_reused_released_and_bounded() {
        use crate::ids::WorkerId;
        let dir = crate::test_tmp::tempdir().unwrap();
        let state = dir.path();
        let a = WorkerId::generate();
        reserve(state, "mini-1", "u@a", &a).unwrap();
        assert_eq!(reserved_id(state, "mini-1", "u@a", |_| false), a);
        // Another destination, or an id registered or recorded since: a new id.
        assert_ne!(reserved_id(state, "mini-1", "u@b", |_| false), a);
        assert_ne!(reserved_id(state, "mini-1", "u@a", |id| id == &a), a);
        assert_ne!(reserved_id(state, "mini-2", "u@a", |_| false), a);
        // Releasing another id keeps it; its own id removes it, and the file.
        release(state, &WorkerId::generate());
        assert_eq!(reserved(state).len(), 1);
        release(state, &a);
        assert!(!state.join(RESERVATIONS).exists());
        release(state, &a);
        // Old entries expire and at most the newest RESERVATION_LIMIT stay.
        let day = 24 * 3600 * 1000;
        let now = 100 * day;
        let entry = |at_ms| Reservation {
            id: WorkerId::generate(),
            ssh: "u@h".into(),
            at_ms,
        };
        let mut all: Reservations = (0..RESERVATION_LIMIT + 3)
            .map(|i| (format!("w{i:02}"), entry(now - i as u64)))
            .collect();
        all.insert("old".into(), entry(now - 31 * day));
        all.insert("edge".into(), entry(now - 30 * day));
        let left = kept(all, now);
        assert_eq!(left.len(), RESERVATION_LIMIT);
        assert!(!left.contains_key("old") && !left.contains_key("edge"));
        assert!(
            left.contains_key("w00") && !left.contains_key(&format!("w{:02}", RESERVATION_LIMIT))
        );
        let few: Reservations = [("edge".to_string(), entry(now - 30 * day))].into();
        assert_eq!(kept(few, now).len(), 1);
        assert_eq!(kept(Reservations::new(), 5).len(), 0);
        // A reservation is written with its time, the stale ones dropped.
        let mut stale = Reservations::new();
        stale.insert("gone".into(), entry(0));
        save_reservations(state, &stale).unwrap();
        reserve(state, "mini-3", "u@c", &a).unwrap();
        let now_kept = reserved(state);
        assert_eq!(now_kept.keys().collect::<Vec<_>>(), ["mini-3"]);
        assert!(now_kept["mini-3"].at_ms > 0);
    }
}
