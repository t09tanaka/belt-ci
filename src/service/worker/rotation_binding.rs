//! Write-ahead authorization for the worker binding when the group key switches.
use super::*;
pub(super) use crate::worker::rekey::reconcile;
use crate::worker::rekey::{authorize, digest};

pub(in crate::service) fn expected(
    path: &Path,
    cluster: &ClusterId,
    worker: &WorkerId,
) -> anyhow::Result<Vec<u8>> {
    let mut key = Vec::new();
    resident::secure_file(path, false)?
        .take(4097)
        .read_to_end(&mut key)?;
    Ok(serde_json::to_vec(&(1, cluster, worker, digest(&key)))?)
}

pub(crate) fn prepare(spec: &crate::service::bootstrap::Spec, next: &Path) -> anyhow::Result<()> {
    if spec.state_dir != spec.worker_state_dir {
        return Ok(());
    }
    let dir = &spec.worker_state_dir;
    let binding = dir.join("worker-binding.json");
    // A receiving-only member can rotate before it has ever run the
    // persistent worker. Only an existing enrollment binding needs updating.
    let binding_file = match resident::secure_file(&binding, false) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let cluster = spec
        .expected_cluster
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("worker group missing"))?;
    let current = expected(&spec.cluster_key_path, cluster, &spec.worker_id)?;
    let mut existing = Vec::new();
    binding_file.take(LIMIT + 1).read_to_end(&mut existing)?;
    reconcile(dir, &existing, &current)?;
    let next = expected(next, cluster, &spec.worker_id)?;
    authorize(dir, &current, &next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::bootstrap::Spec;
    use crate::worker::rekey::INTENT;

    #[test]
    fn restart_after_rotation_accepts_only_the_authorized_key_and_identity() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let cluster = ClusterId::generate();
        let worker = WorkerId::parse("w1").unwrap();
        let key = dir.path().join("cluster.key");
        let next = crate::group::next_key_path(&key);
        crate::secrets::key::init(&key).unwrap();
        crate::secrets::key::init(&next).unwrap();
        let spec = WorkerSpec {
            schema: 1,
            expected_cluster: cluster.clone(),
            worker_id: worker.clone(),
            state_dir: dir.path().to_owned(),
            cluster_key_path: key.clone(),
            executable: PathBuf::from("/belt"),
            env: BTreeMap::new(),
            config: String::new(),
        };
        bind(&spec).unwrap();
        prepare(
            &Spec {
                state_dir: spec.state_dir.clone(),
                worker_state_dir: spec.state_dir.clone(),
                worker_id: worker,
                cluster_key_path: key.clone(),
                executable: spec.executable.clone(),
                env: spec.env.clone(),
                repo_root: None,
                expected_cluster: Some(cluster),
                managed_service: None,
            },
            &next,
        )
        .unwrap();
        bind(&spec).unwrap();
        std::fs::rename(next, &key).unwrap();
        let mut foreign = spec.clone();
        foreign.worker_id = WorkerId::parse("w2").unwrap();
        assert!(bind(&foreign).is_err());
        bind(&spec).unwrap();
        bind(&spec).unwrap();
        std::fs::remove_file(&key).unwrap();
        crate::secrets::key::init(&key).unwrap();
        assert!(bind(&spec).is_err());
    }

    /// An enrolled worker whose `send-key` has staged a new key.
    fn enrolled(dir: &Path) -> (WorkerSpec, crate::storage::WorkerStore) {
        let spec = WorkerSpec {
            schema: 1,
            expected_cluster: ClusterId::generate(),
            worker_id: WorkerId::parse("w1").unwrap(),
            state_dir: dir.to_owned(),
            cluster_key_path: dir.join("cluster.key"),
            executable: PathBuf::from("/belt"),
            env: BTreeMap::new(),
            config: String::new(),
        };
        crate::secrets::key::init(&spec.cluster_key_path).unwrap();
        bind(&spec).unwrap();
        let store = crate::storage::WorkerStore::open(dir, &spec.worker_id).unwrap();
        (spec, store)
    }

    fn stage_send_key(dir: &Path) -> crate::secrets::key::ClusterKey {
        let other = dir.join("other.key");
        crate::secrets::key::init(&other).unwrap();
        let key = crate::secrets::key::load(&other).unwrap();
        crate::worker::rekey::stage(dir, &key).unwrap();
        key
    }

    /// A non-empty directory where a file is expected stops `finish` there.
    fn block(path: &Path) {
        std::fs::create_dir(path).unwrap();
        std::fs::write(path.join("x"), b"").unwrap();
    }

    #[test]
    fn a_send_key_that_died_after_installing_the_key_can_start_again() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let (spec, store) = enrolled(dir.path());
        stage_send_key(dir.path());
        let before = std::fs::read(&spec.cluster_key_path).unwrap();
        let next = crate::group::next_key_path(&spec.cluster_key_path);
        block(&next);
        let finish = || crate::worker::rekey::finish(dir.path(), &spec.cluster_key_path, &store);
        finish().unwrap_err();
        assert_ne!(std::fs::read(&spec.cluster_key_path).unwrap(), before);
        bind(&spec).unwrap();
        std::fs::remove_dir_all(&next).unwrap();
        finish().unwrap();
        bind(&spec).unwrap();
        assert!(!dir.path().join(INTENT).exists());
    }

    #[test]
    fn a_send_key_keeps_the_authorization_of_an_unapplied_group_rotation() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let (spec, store) = enrolled(dir.path());
        // The group switched its key; this worker has not restarted since.
        let next = crate::group::next_key_path(&spec.cluster_key_path);
        crate::secrets::key::init(&next).unwrap();
        prepare(
            &Spec {
                state_dir: spec.state_dir.clone(),
                worker_state_dir: spec.state_dir.clone(),
                worker_id: spec.worker_id.clone(),
                cluster_key_path: spec.cluster_key_path.clone(),
                executable: spec.executable.clone(),
                env: spec.env.clone(),
                repo_root: None,
                expected_cluster: Some(spec.expected_cluster.clone()),
                managed_service: None,
            },
            &next,
        )
        .unwrap();
        std::fs::rename(&next, &spec.cluster_key_path).unwrap();
        stage_send_key(dir.path());
        let mut staged = spec.cluster_key_path.clone().into_os_string();
        staged.push(".installing");
        block(Path::new(&staged));
        crate::worker::rekey::finish(dir.path(), &spec.cluster_key_path, &store).unwrap_err();
        bind(&spec).unwrap();
    }
}
