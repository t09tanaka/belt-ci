//! Detached process bootstrap. Service registration and public init are separate.
use super::resident::{self, Client, Operation, Reply, Resident};
use crate::config::{self, runtime::WorkerInputs, Overlay};
use crate::ids::{ClusterId, WorkerBootId, WorkerId};
use crate::storage::CoordinatorStore;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

const LIMIT: u64 = 262_144;
const STARTUP: Duration = Duration::from_secs(20);

/// Paths, persistent worker identity, and environment are chosen by the caller.
/// No config/key/identity is implicitly created, and no global environment changes.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub state_dir: PathBuf,
    pub worker_state_dir: PathBuf,
    pub worker_id: WorkerId,
    pub cluster_key_path: PathBuf,
    pub executable: PathBuf,
    pub env: BTreeMap<String, String>,
    pub repo_root: Option<PathBuf>,
    pub expected_cluster: Option<ClusterId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed_service: Option<PathBuf>,
}

/// A retained service input. The creator owns its lifecycle; retain across service
/// restarts. A future uninstaller must verify this digest and file identity before
/// removing it; this module never deletes/replaces an existing input.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedInput {
    pub path: PathBuf,
    pub sha256: String,
    pub device: u64,
    pub inode: u64,
}

/// Publish a bounded private launch input. An identical existing file is accepted;
/// any other content or unsafe metadata is refused without modification.
pub fn write_input(path: &Path, spec: &Spec) -> anyhow::Result<ManagedInput> {
    use sha2::{Digest, Sha256};
    validate_paths(spec)?;
    resident::validate_components(path)?;
    resident::check_private_dir(
        path.parent()
            .ok_or_else(|| anyhow::anyhow!("input parent missing"))?,
    )?;
    let bytes = serde_json::to_vec(spec)?;
    anyhow::ensure!(bytes.len() as u64 <= LIMIT, "bootstrap input too large");
    let mut temporary =
        crate::platform::owned_temp::file_in(path.parent().expect("checked parent"))?;
    temporary.write_all(&bytes)?;
    temporary.as_file().sync_all()?;
    match temporary.persist_noclobber(path) {
        Ok(_) => {}
        Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
            let mut existing = Vec::new();
            resident::secure_file(path, false)?
                .take(LIMIT + 1)
                .read_to_end(&mut existing)?;
            anyhow::ensure!(existing == bytes, "existing bootstrap input differs");
        }
        Err(e) => return Err(e.error.into()),
    }
    use std::os::unix::fs::MetadataExt;
    let meta = resident::secure_file(path, false)?.metadata()?;
    File::open(path.parent().expect("checked parent"))?.sync_all()?;
    Ok(ManagedInput {
        path: path.to_owned(),
        sha256: format!("{:x}", Sha256::digest(&bytes)),
        device: meta.dev(),
        inode: meta.ino(),
    })
}

/// Shared service argv: private values remain in the retained input, never argv.
pub fn daemon_argv(input: &Path) -> anyhow::Result<Vec<String>> {
    resident::validate_components(input)?;
    Ok(vec![
        "daemon".into(),
        "--input".into(),
        input
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("input path must be UTF-8"))?
            .into(),
    ])
}

type Identity = (ClusterId, crate::ids::CoordinatorId);
/// [`validate`], with what the managed journal it read says the identity
/// is (`None` for a service that is not managed).
fn validate_with_identity(spec: &Spec) -> anyhow::Result<Option<anyhow::Result<Identity>>> {
    if spec.managed_service.is_some() {
        validate_paths(spec)
            .and_then(|()| super::init::validated_identity(spec))
            .map(Some)
            .map_err(super::init::binding_unconfirmed)
    } else {
        validate_paths(spec).map(|()| None)
    }
}
/// The identity a managed daemon binds to: the one its validation read,
/// unless the journal was rewritten since (`rewritten`, a key switch that
/// was settled) or did not give one; then the journal is validated and
/// read again.
fn bound_identity(
    spec: &Spec,
    validated: Option<anyhow::Result<Identity>>,
    rewritten: bool,
) -> anyhow::Result<Option<Identity>> {
    if spec.managed_service.is_none() {
        return Ok(None);
    }
    match validated {
        Some(Ok(identity)) if !rewritten => Ok(Some(identity)),
        _ => super::init::managed_identity(spec).map(Some),
    }
}
fn validate(spec: &Spec) -> anyhow::Result<()> {
    if spec.managed_service.is_some() {
        validate_paths(spec)
            .and_then(|()| super::init::validate_managed(spec))
            .map_err(super::init::binding_unconfirmed)
    } else {
        validate_paths(spec)
    }
}
fn validate_paths(spec: &Spec) -> anyhow::Result<()> {
    resident::check_private_dir(&spec.state_dir)?;
    resident::check_private_dir(&spec.worker_state_dir)?;
    distinct_state_dirs(&spec.state_dir, &spec.worker_state_dir)?;
    resident::validate_components(&spec.executable)?;
    anyhow::ensure!(
        spec.repo_root.as_ref().is_none_or(|p| p.is_absolute()),
        "project root must be absolute"
    );
    let mut key_file = resident::secure_file(&spec.cluster_key_path, false)?;
    crate::secrets::key::load_opened(&spec.cluster_key_path, &mut key_file)?;
    if spec.expected_cluster.is_some() {
        let _ = read_cluster(spec)?;
    }
    Ok(())
}

/// The worker's state directory is not the parent's (review round 1, L4):
/// the worker's received pass deletes sources of its own store, and the
/// parent's store must never be taken for one. Compared as canonical
/// paths, as init compares its journal's paths.
fn distinct_state_dirs(state: &Path, worker: &Path) -> anyhow::Result<()> {
    anyhow::ensure!(
        std::fs::canonicalize(state)? != std::fs::canonicalize(worker)?,
        "the worker state directory is the parent's state directory"
    );
    Ok(())
}

fn startup_lock(state: &Path) -> anyhow::Result<File> {
    let path = state.join("startup.lock");
    resident::validate_components(&path)?;
    // The private state directory prevents an untrusted user from substituting it.
    let created = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path);
    match created {
        Ok(file) => drop(file),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e.into()),
    }
    Ok(resident::secure_file(&path, true)?)
}

fn read_store(spec: &Spec) -> anyhow::Result<CoordinatorStore> {
    // Read-only inspection never takes ownership, creates state, or increments epoch.
    resident::reject_symlinks(&spec.state_dir)?;
    let db = spec.state_dir.join("coordinator.db");
    resident::validate_components(&db)?;
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::symlink_metadata(&db)?;
    anyhow::ensure!(
        meta.is_file() && meta.nlink() == 1 && meta.uid() == rustix::process::geteuid().as_raw(),
        "unsafe coordinator database"
    );
    let store = CoordinatorStore::open_read_only(&spec.state_dir)?;
    let cluster = store.cluster_id().clone();
    if let Some(expected) = &spec.expected_cluster {
        anyhow::ensure!(expected == &cluster, "foreign coordinator cluster");
    }
    Ok(store)
}
fn read_cluster(spec: &Spec) -> anyhow::Result<ClusterId> {
    Ok(read_store(spec)?.cluster_id().clone())
}
/// Validate credentials, identities, private paths and schema without writes.
pub(crate) fn read_only_store(spec: &Spec) -> anyhow::Result<CoordinatorStore> {
    validate(spec)?;
    read_store(spec)
}
/// The running owner's client; never starts one.
pub(crate) fn load_client(spec: &Spec) -> anyhow::Result<Client> {
    Client::load(&spec.state_dir, read_cluster(spec)?)
}

/// Connect to the owner or start one while holding a separate startup lock.
/// The child owns the writable store; caller exit does not stop the child.
pub(crate) async fn connect_managed<L: super::macos::Launcher>(
    spec: &Spec,
    launcher: &mut L,
) -> anyhow::Result<Client> {
    anyhow::ensure!(spec.managed_service.is_some(), "managed marker required");
    super::init::managed_health(spec, launcher)
        .await
        .map_err(super::init::binding_unconfirmed)?;
    load_client(spec)
}

pub async fn ensure(spec: Spec) -> anyhow::Result<Client> {
    if spec.managed_service.is_some() {
        return connect_managed(&spec, &mut super::worker_service::HostLauncher::native()).await;
    }
    let copy = spec.clone();
    let lock = tokio::task::spawn_blocking(move || -> anyhow::Result<File> {
        validate(&copy)?;
        startup_lock(&copy.state_dir)
    })
    .await??;
    let deadline = tokio::time::Instant::now() + STARTUP;
    loop {
        match lock.try_lock() {
            Ok(()) => break,
            Err(TryLockError::WouldBlock) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(e) => return Err(anyhow::anyhow!("resident startup lock: {e}")),
        }
    }
    let _lock = crate::platform::flock::HeldLock::new(lock);
    let copy = spec.clone();
    let existing = tokio::task::spawn_blocking(move || load_client(&copy)).await?;
    if let Ok(client) = existing {
        if matches!(
            client.request(Operation::Ping).await,
            Ok(Reply::Ready { .. })
        ) {
            return Ok(client);
        }
    }
    let bytes = serde_json::to_vec(&spec)?;
    anyhow::ensure!(bytes.len() as u64 <= LIMIT, "bootstrap input too large");
    let mut command = tokio::process::Command::new(&spec.executable);
    command
        .arg("daemon")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command.env_clear().envs(&spec.env);
    // A distinct process group prevents caller-terminal Ctrl-C from reaching owner.
    command.process_group(0);
    let mut child = command.spawn()?;
    let startup = async {
        let mut input = child.stdin.take().expect("piped stdin");
        input.write_all(&bytes).await?;
        input.shutdown().await?;
        drop(input);
        loop {
            if let Some(status) = child.try_wait()? {
                anyhow::bail!("resident exited during startup: {status}");
            }
            let copy = spec.clone();
            if let Ok(client) = tokio::task::spawn_blocking(move || load_client(&copy)).await? {
                if matches!(
                    client.request(Operation::Ping).await,
                    Ok(Reply::Ready { .. })
                ) {
                    return Ok(client);
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    match tokio::time::timeout_at(deadline, startup).await {
        Ok(Ok(client)) => {
            // Reap this child when the caller stays alive; dropping the runtime detaches it.
            tokio::spawn(async move {
                let _ = child.wait().await;
            });
            Ok(client)
        }
        result => {
            // Only our own Child handle is signalled; never a PID from a state file.
            let _ = child.kill().await;
            let _ = child.wait().await;
            match result {
                Ok(Err(e)) => Err(e),
                Err(_) => anyhow::bail!("resident startup timed out"),
                Ok(Ok(_)) => unreachable!(),
            }
        }
    }
}

/// Read the retained private input without creating any runtime state.
pub fn read_input(path: &Path) -> anyhow::Result<Spec> {
    resident::check_private_dir(
        path.parent()
            .ok_or_else(|| anyhow::anyhow!("input parent missing"))?,
    )?;
    let mut bytes = Vec::new();
    resident::secure_file(path, false)?
        .take(LIMIT + 1)
        .read_to_end(&mut bytes)?;
    anyhow::ensure!(bytes.len() as u64 <= LIMIT, "bootstrap input too large");
    let spec: Spec = serde_json::from_slice(&bytes)?;
    validate(&spec)?;
    Ok(spec)
}

/// Hidden process entry. Stdin is one bounded, private bootstrap specification.
pub fn daemon_main(input: Option<&Path>) -> i32 {
    // Only the error of the latest start is kept in `resident-error`; the
    // rest of what the resident prints goes to a bounded log beside the input
    // (launchd would send it to /dev/null).
    // (Not in unit tests: it would redirect the test process's own stderr.)
    #[cfg(not(test))]
    if let Some(input) = input {
        super::stderr_log::capture(input, RESIDENT_LOG);
    }
    let error_file = input
        .and_then(Path::parent)
        .map(|dir| dir.join(STARTUP_ERROR));
    if let Some(file) = &error_file {
        let _ = std::fs::remove_file(file);
    }
    let result = (|| -> anyhow::Result<()> {
        let mut bytes = Vec::new();
        match input {
            Some(path) => {
                resident::check_private_dir(
                    path.parent()
                        .ok_or_else(|| anyhow::anyhow!("input parent missing"))?,
                )?;
                resident::secure_file(path, false)?
                    .take(LIMIT + 1)
                    .read_to_end(&mut bytes)?;
            }
            None => {
                std::io::stdin().take(LIMIT + 1).read_to_end(&mut bytes)?;
            }
        }
        anyhow::ensure!(bytes.len() as u64 <= LIMIT, "bootstrap input too large");
        let spec: Spec = serde_json::from_slice(&bytes)?;
        if spec.managed_service.is_some() {
            anyhow::ensure!(
                input
                    == spec
                        .managed_service
                        .as_ref()
                        .and_then(|p| p.parent())
                        .map(|p| p.join("coordinator.json"))
                        .as_deref(),
                "managed daemon requires its retained input path"
            );
        }
        let identity = validate_with_identity(&spec)?;
        // A key switch that stopped between its two journal writes is
        // resolved in memory by `validate`; write it down before going on.
        let rewritten = super::init::settle_key_change(&spec)?;
        let binding = bound_identity(&spec, identity, rewritten)?;
        let config = config::load::load(&spec.env, spec.repo_root.as_deref(), &Overlay::default())?;
        let boot = crate::platform::boot_id()
            .ok_or_else(|| anyhow::anyhow!("OS boot identity unavailable"))?;
        let inputs = resident::Inputs {
            state_dir: spec.state_dir,
            worker: WorkerInputs {
                state_dir: spec.worker_state_dir,
                worker_id: spec.worker_id,
                boot_id: WorkerBootId::parse(&boot)?,
                supervisor_exe: spec.executable,
                cluster_key_path: spec.cluster_key_path,
                env: spec.env,
            },
            collection_interval: Duration::from_millis(100),
            collection: Default::default(),
        };
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(async {
                Resident::start_bound(&config, inputs, binding)
                    .await?
                    .run()
                    .await
            })
    })();
    match result {
        Ok(()) => 0,
        Err(e) => {
            let _ = writeln!(std::io::stderr(), "error: {e}");
            if let Some(file) = &error_file {
                let _ = write_startup_error(file, &format!("{e:#}"));
            }
            1
        }
    }
}

/// The file beside a managed daemon's input that holds why its latest start
/// failed (`belt upgrade` reports it). Gone while the latest start goes on.
pub(crate) const STARTUP_ERROR: &str = "resident-error";
/// The file beside the input that holds the daemon's stderr (and
/// `resident.log.1`, the one before it), bounded by `stderr_log::CAP`.
#[cfg_attr(test, allow(dead_code))] // only `daemon_main` uses it, and not in unit tests
pub(crate) const RESIDENT_LOG: &str = "resident.log";
const STARTUP_ERROR_LIMIT: usize = 4096;

fn write_startup_error(file: &Path, text: &str) -> std::io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut end = text.len().min(STARTUP_ERROR_LIMIT);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(file)?
        .write_all(&text.as_bytes()[..end])
}

/// Why the latest start of the managed daemon whose input is `input` failed,
/// if it did.
pub(crate) fn startup_error(input: &Path) -> Option<String> {
    let file = input.parent()?.join(STARTUP_ERROR);
    let meta = std::fs::symlink_metadata(&file).ok()?;
    if !meta.is_file() || meta.len() > STARTUP_ERROR_LIMIT as u64 {
        return None;
    }
    std::fs::read_to_string(file).ok()
}

/// Connect only: service health must never spawn a detached fallback owner.
pub async fn health(spec: &Spec) -> anyhow::Result<Reply> {
    validate(spec)?;
    connected_health(spec).await
}
/// [`health`] for a caller that has just validated the managed journal
/// itself (`init::managed_health`, which validates it again after the
/// check): the paths are validated again, the journal is not.
pub(crate) async fn health_of_validated(spec: &Spec) -> anyhow::Result<Reply> {
    validate_paths(spec).map_err(|e| {
        if spec.managed_service.is_some() {
            super::init::binding_unconfirmed(e)
        } else {
            e
        }
    })?;
    connected_health(spec).await
}
async fn connected_health(spec: &Spec) -> anyhow::Result<Reply> {
    let client = load_client(spec)?;
    let reply = client.request(Operation::Health).await?;
    match &reply {
        Reply::Health {
            cluster_id,
            worker_id,
            ready: true,
            ..
        } if cluster_id == client.cluster_id() && worker_id == &spec.worker_id => Ok(reply),
        _ => anyhow::bail!("resident identity/readiness unconfirmed"),
    }
}

#[cfg(test)]
mod state_dir_tests {
    use super::distinct_state_dirs;

    /// A managed daemon that cannot start leaves why beside its input, and
    /// a start that gets further removes what an earlier one left.
    #[test]
    fn a_failed_start_leaves_its_error_beside_the_input() {
        use std::os::unix::fs::PermissionsExt;
        let root = crate::test_tmp::tempdir().unwrap();
        let dir = root.path().join("config");
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        let input = dir.join("coordinator.json");
        std::fs::write(&input, "{}").unwrap();
        assert_eq!(super::daemon_main(Some(&input)), 1);
        assert_eq!(
            super::startup_error(&input).as_deref(),
            Some("unsafe resident directory")
        );
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&input, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(super::daemon_main(Some(&input)), 1);
        let second = super::startup_error(&input).unwrap();
        assert_ne!(second, "unsafe resident directory", "{second}");
    }

    /// A managed daemon binds to the identity its validation read, unless a
    /// key switch was settled since (the journal was rewritten) or that read
    /// gave none: then the journal is read again (here it is missing, so the
    /// read again fails, which shows it happened).
    #[test]
    fn the_identity_is_read_again_only_after_the_journal_was_rewritten() {
        use super::{bound_identity, Spec};
        let root = crate::test_tmp::tempdir().unwrap();
        let mut spec = Spec {
            state_dir: root.path().join("state"),
            worker_state_dir: root.path().join("worker"),
            worker_id: crate::ids::WorkerId::parse("local").unwrap(),
            cluster_key_path: root.path().join("cluster.key"),
            executable: root.path().join("belt"),
            env: Default::default(),
            repo_root: None,
            expected_cluster: None,
            managed_service: Some(root.path().join("init.json")),
        };
        let identity = (
            crate::ids::ClusterId::generate(),
            crate::ids::CoordinatorId::generate(),
        );
        let read = || Some(Ok(identity.clone()));
        assert_eq!(
            bound_identity(&spec, read(), false).unwrap(),
            Some(identity.clone())
        );
        assert!(bound_identity(&spec, read(), true).is_err());
        let missing = Some(Err(anyhow::anyhow!("cluster binding missing")));
        assert!(bound_identity(&spec, missing, false).is_err());
        spec.managed_service = None;
        assert_eq!(bound_identity(&spec, None, true).unwrap(), None);
    }

    /// Review round 1, L4: a worker state directory that resolves to the
    /// parent's (the same path, or another path to it) is refused.
    #[test]
    fn the_worker_state_dir_may_not_be_the_parents() {
        let root = crate::test_tmp::tempdir().unwrap();
        let state = root.path().join("state");
        let worker = root.path().join("worker");
        std::fs::create_dir(&state).unwrap();
        std::fs::create_dir(&worker).unwrap();
        distinct_state_dirs(&state, &worker).unwrap();
        assert!(distinct_state_dirs(&state, &state).is_err());
        let alias = root.path().join("alias");
        std::os::unix::fs::symlink(&state, &alias).unwrap();
        assert!(distinct_state_dirs(&state, &alias).is_err());
        assert!(distinct_state_dirs(&state, &state.join("../state")).is_err());
    }
}
