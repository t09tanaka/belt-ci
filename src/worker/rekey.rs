//! Local send-key handoff. The marker contains only a fresh ULID; key bytes
//! live in a private key file, never a command argument or journal.
use crate::{ids::WorkerBootId, storage::WorkerStore};
use std::{io::Write, path::Path};

pub(crate) const PENDING: &str = "send-key.pending";
const KEY: &str = "send-key.key";
const INSTANCE: &str = "worker-instance";

pub(crate) fn write(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let parent = path.parent().unwrap();
    let mut file = crate::platform::owned_temp::file_in(parent)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    file.persist(path).map_err(|e| e.error)?;
    std::fs::File::open(parent)?.sync_all()
}
pub(crate) fn read(state: &Path, name: &str) -> std::io::Result<Option<String>> {
    use std::io::Read;
    match crate::service::resident::secure_file(&state.join(name), false) {
        Ok(file) => {
            let mut text = String::new();
            file.take(128).read_to_string(&mut text)?;
            Ok(Some(text))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}
pub(crate) fn identity(state: &Path, boot: &WorkerBootId) -> anyhow::Result<WorkerBootId> {
    match read(state, INSTANCE)? {
        Some(instance) => {
            ulid::Ulid::from_string(&instance)?;
            Ok(WorkerBootId::parse(&format!("{boot}.{instance}"))?)
        }
        None => Ok(boot.clone()),
    }
}
/// The identity a pending send-key will publish, so the agent can advertise
/// it before `finish` removes the marker (pending still fences new work).
pub(crate) fn pending_identity(
    state: &Path,
    boot: &WorkerBootId,
) -> anyhow::Result<Option<WorkerBootId>> {
    match read(state, PENDING)? {
        Some(instance) => {
            ulid::Ulid::from_string(&instance)?;
            Ok(Some(WorkerBootId::parse(&format!("{boot}.{instance}"))?))
        }
        None => Ok(None),
    }
}
pub(crate) fn pending(state: &Path) -> bool {
    // An unreadable request also fences new work.
    !matches!(read(state, PENDING), Ok(None))
}
fn cleanup_stray_key(state: &Path) -> std::io::Result<()> {
    if read(state, PENDING)?.is_none() {
        match std::fs::remove_file(state.join(KEY)) {
            Ok(()) => std::fs::File::open(state)?.sync_all()?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
/// Where the new key waits while it is published: a fixed name beside the key,
/// so a crash leftover is found and removed (a random name was never).
fn staged_key_path(key_path: &Path) -> std::path::PathBuf {
    let mut name = key_path.as_os_str().to_owned();
    name.push(".installing");
    name.into()
}
/// Remove a leftover without following it: a symlink at the name is removed
/// as a link, whatever it points at.
fn remove_staged_key(staged: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(staged) {
        Ok(()) => std::fs::File::open(staged.parent().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "key parent missing")
        })?)?
        .sync_all(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}
/// Create exclusively (no existing file or link at the name is opened), 0600.
fn stage_new_key(staged: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(staged)?;
    file.write_all(bytes)?;
    file.sync_all()
}
pub(crate) fn stage(state: &Path, key: &crate::secrets::key::ClusterKey) -> anyhow::Result<String> {
    anyhow::ensure!(
        !pending(state),
        "send-key already pending; wait for the agent to finish it"
    );
    cleanup_stray_key(state)?;
    let instance = ulid::Ulid::new().to_string();
    let text: String = key.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
    write(&state.join(KEY), format!("{text}\n").as_bytes())?;
    write(&state.join(PENDING), instance.as_bytes())?;
    Ok(instance)
}
/// The write-ahead authorization of a binding change: a key switch records it
/// first, so a start between the key and the binding can finish the change.
pub(crate) const INTENT: &str = "worker-binding-rotation.json";

#[derive(serde::Serialize, serde::Deserialize)]
struct BindingChange {
    from: String,
    to: String,
}

pub(crate) fn digest(bytes: &[u8]) -> String {
    use sha2::Digest;
    format!("{:x}", sha2::Sha256::digest(bytes))
}

/// Authorize, durably and before the key file moves, the change of the
/// binding from `from` to `to`.
pub(crate) fn authorize(state: &Path, from: &[u8], to: &[u8]) -> anyhow::Result<()> {
    let change = BindingChange {
        from: digest(from),
        to: digest(to),
    };
    write(&state.join(INTENT), &serde_json::to_vec(&change)?)?;
    Ok(())
}

/// Write the binding `expected` if `existing` is it already or an authorized
/// change leads there; refuse any other binding.
pub(crate) fn reconcile(state: &Path, existing: &[u8], expected: &[u8]) -> anyhow::Result<()> {
    if existing == expected {
        return Ok(());
    }
    authorized(state, existing, expected)?;
    write(&state.join("worker-binding.json"), expected)?;
    // Keeping a committed intent is harmless. Both sides, including the
    // previous binding, must match; the next rotation replaces it atomically.
    Ok(())
}

fn authorized(state: &Path, existing: &[u8], expected: &[u8]) -> anyhow::Result<()> {
    use std::io::Read;
    let file = crate::service::resident::secure_file(&state.join(INTENT), false)
        .map_err(|_| anyhow::anyhow!("foreign worker enrollment binding"))?;
    let change: BindingChange = serde_json::from_reader(std::io::BufReader::new(file.take(4096)))?;
    anyhow::ensure!(
        change.from == digest(existing) && change.to == digest(expected),
        "foreign worker enrollment binding"
    );
    Ok(())
}

/// The enrollment binding as it is and as it must be once `text` is the key,
/// or `None` when this worker has no binding.
fn rebinding(
    state: &Path,
    key_path: &Path,
    text: &str,
    store: &WorkerStore,
) -> anyhow::Result<Option<(Vec<u8>, Vec<u8>)>> {
    use std::io::Read;
    let binding = state.join("worker-binding.json");
    if std::fs::symlink_metadata(&binding).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
    {
        return Ok(None);
    }
    type Binding = (u32, crate::ids::ClusterId, crate::ids::WorkerId, String);
    let load = || -> anyhow::Result<(Vec<u8>, Binding)> {
        let mut bytes = Vec::new();
        crate::service::resident::secure_file(&binding, false)?
            .take(4096)
            .read_to_end(&mut bytes)?;
        let recorded = serde_json::from_slice(&bytes)?;
        Ok((bytes, recorded))
    };
    let (mut existing, mut recorded) = load()?;
    anyhow::ensure!(
        recorded.0 == 1 && &recorded.2 == store.worker_id(),
        "foreign worker enrollment binding"
    );
    // A running agent reads the binding only when it starts, so an earlier
    // group rotation may still be unapplied: apply it before its
    // authorization is replaced. One that does not apply changes nothing.
    if let Ok(current) = std::fs::read(key_path) {
        let mut applied = recorded.clone();
        applied.3 = digest(&current);
        let applied = serde_json::to_vec(&applied)?;
        if authorized(state, &existing, &applied).is_ok() {
            // A failed write stops here, before the authorization is replaced.
            write(&binding, &applied)?;
            (existing, recorded) = load()?;
        }
    }
    recorded.3 = digest(format!("{text}\n").as_bytes());
    let next = serde_json::to_vec(&recorded)?;
    Ok(Some((existing, next)))
}
pub(crate) fn finish(state: &Path, key_path: &Path, store: &WorkerStore) -> anyhow::Result<()> {
    let Some(instance) = read(state, PENDING)? else {
        return Ok(());
    };
    ulid::Ulid::from_string(&instance)?;
    anyhow::ensure!(
        store.list_nonterminal()?.is_empty(),
        "old identity still holds live attempts"
    );
    let key = match crate::secrets::key::load(&state.join(KEY)) {
        Ok(key) => key,
        Err(error) => {
            // A crash after removing the staged key but before the marker:
            // only the already-published instance can complete this prefix.
            anyhow::ensure!(
                read(state, INSTANCE)?.as_ref() == Some(&instance),
                "{error}"
            );
            crate::secrets::key::load(key_path)?
        }
    };
    let text: String = key.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
    // Receiving-only services bind their enrollment to the key file digest.
    // Keep that existing binding usable on restart; do not create a new one.
    // The change is authorized before the key moves: a crash in between is
    // finished by the next start of the worker.
    let rebound = rebinding(state, key_path, &text, store)?;
    if let Some((from, to)) = &rebound {
        authorize(state, from, to)?;
    }
    let staged = staged_key_path(key_path);
    remove_staged_key(&staged)?;
    let published = stage_new_key(&staged, format!("{text}\n").as_bytes())
        .map_err(anyhow::Error::from)
        .and_then(|()| crate::service::init::install_key(&staged, key_path));
    if published.is_err() {
        // A retry creates it again; never leave a key file behind.
        let _ = remove_staged_key(&staged);
    }
    published?;
    match std::fs::remove_file(crate::group::next_key_path(key_path)) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    if let Some((_, to)) = &rebound {
        write(&state.join("worker-binding.json"), to)?;
        match std::fs::remove_file(state.join(INTENT)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    store.observe_group_key(&crate::group::fingerprint(&key))?;
    store.drop_next_group_key()?;
    write(&state.join(INSTANCE), instance.as_bytes())?;
    write(&key_path.with_extension("connections"), instance.as_bytes())?;
    for name in [KEY, "group-rotation.json"] {
        match std::fs::remove_file(state.join(name)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    std::fs::remove_file(state.join(PENDING))?;
    std::fs::File::open(state)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stray_key_is_removed_but_pending_key_is_preserved() {
        let dir = crate::test_tmp::tempdir().unwrap();
        write(&dir.path().join(KEY), b"stray").unwrap();
        cleanup_stray_key(dir.path()).unwrap();
        assert!(!dir.path().join(KEY).exists());
        write(&dir.path().join(PENDING), b"pending").unwrap();
        write(&dir.path().join(KEY), b"retained").unwrap();
        cleanup_stray_key(dir.path()).unwrap();
        assert_eq!(read(dir.path(), KEY).unwrap().as_deref(), Some("retained"));
    }
    #[test]
    fn a_crash_leftover_of_the_staged_key_is_replaced_and_a_link_is_not_followed() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let dir = crate::test_tmp::tempdir().unwrap();
        let key = dir.path().join("worker-cluster.key");
        let staged = staged_key_path(&key);
        assert_eq!(staged, dir.path().join("worker-cluster.key.installing"));
        std::fs::write(&staged, b"crash leftover").unwrap();
        remove_staged_key(&staged).unwrap();
        assert!(!staged.exists());
        remove_staged_key(&staged).unwrap();
        stage_new_key(&staged, b"new\n").unwrap();
        assert_eq!(std::fs::read(&staged).unwrap(), b"new\n");
        let mode = std::fs::metadata(&staged).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert!(stage_new_key(&staged, b"again").is_err());
        std::fs::remove_file(&staged).unwrap();
        let victim = dir.path().join("victim");
        std::fs::write(&victim, b"untouched").unwrap();
        symlink(&victim, &staged).unwrap();
        assert!(stage_new_key(&staged, b"new").is_err());
        assert_eq!(std::fs::read(&victim).unwrap(), b"untouched");
        remove_staged_key(&staged).unwrap();
        assert!(std::fs::symlink_metadata(&staged).is_err());
        assert_eq!(std::fs::read(&victim).unwrap(), b"untouched");
    }
}
