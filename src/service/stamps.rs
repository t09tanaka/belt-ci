//! Stamps of the files a validated read-only handle came from. Validating a
//! spec reads (and, for a managed service, hashes) its input, the
//! configuration, the managed journal and every file it holds receipts of,
//! and checks the private state directories. A caller that keeps what it
//! validated (`wait`, `top`) takes these stamps before the validation and
//! validates again once they differ.
use super::bootstrap::Spec;
use std::collections::BTreeMap;
use std::path::Path;

/// Device and inode, then three to five numbers by [`Kind`].
pub(crate) type Stamp = (u64, u64, u64, i64, i64, i64, i64);

#[derive(Clone, Copy)]
enum Kind {
    /// What the file holds: size, modification and change times.
    Content,
    /// Only which file it is (the database is written all the time).
    Identity,
    /// A directory: its mode and owner (it gains and loses entries all the
    /// time).
    Directory,
}

fn stamp(path: &Path, kind: Kind) -> Option<Stamp> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::symlink_metadata(path).ok()?;
    Some(match kind {
        Kind::Content => (
            m.dev(),
            m.ino(),
            m.size(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        ),
        Kind::Identity => (m.dev(), m.ino(), 0, 0, 0, 0, 0),
        Kind::Directory => (
            m.dev(),
            m.ino(),
            u64::from(m.mode()),
            i64::from(m.uid()),
            0,
            0,
            0,
        ),
    })
}

/// The stamps of every file validating `spec` reads, `env` being the
/// environment its input is found with: the input and the configuration,
/// the managed journal and the files it holds receipts of (the service
/// definition among them), the cluster key, the binary, the state
/// directories, and which file the database is. Any change to one of them
/// changes the stamps.
pub(crate) fn of(env: &BTreeMap<String, String>, spec: &Spec) -> Vec<Option<Stamp>> {
    let mut content = Vec::new();
    if let Ok(user) = crate::config::paths::user_config_path(env) {
        if let Some(dir) = user.parent() {
            content.push(dir.join("coordinator.json"));
        }
        content.push(user);
    }
    if let Some(journal) = &spec.managed_service {
        content.push(journal.clone());
        content.extend(super::init::managed_files(journal));
    }
    content.push(spec.cluster_key_path.clone());
    content.push(spec.executable.clone());
    if let Some(root) = &spec.repo_root {
        content.push(crate::config::paths::project_config_path(root));
        content.push(crate::config::paths::legacy_config_path(root));
    }
    let mut stamps: Vec<_> = content.iter().map(|f| stamp(f, Kind::Content)).collect();
    for dir in [&spec.state_dir, &spec.worker_state_dir] {
        stamps.push(stamp(dir, Kind::Directory));
    }
    stamps.push(stamp(
        &spec.state_dir.join("coordinator.db"),
        Kind::Identity,
    ));
    stamps
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// A refresh goes on with what an earlier one validated only while every
    /// file it came from is as it was: a configuration file written again, a
    /// key put in place by a rename, another database file or a state
    /// directory whose mode changed each change the stamps; writes to the
    /// database and new entries in the state directory do not.
    #[test]
    fn the_stamps_change_with_the_files_a_validation_reads() {
        let home = crate::test_tmp::tempdir().unwrap();
        let config = home.path().join(".config/belt");
        let (state, worker, repo) = (
            home.path().join("state"),
            home.path().join("worker"),
            home.path().join("repo"),
        );
        for dir in [&config, &state, &worker, &repo] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let env = BTreeMap::from([("HOME".to_string(), home.path().display().to_string())]);
        let spec = Spec {
            state_dir: state.clone(),
            worker_state_dir: worker.clone(),
            worker_id: crate::ids::WorkerId::parse("local").unwrap(),
            cluster_key_path: config.join("cluster.key"),
            executable: home.path().join("belt"),
            env: env.clone(),
            repo_root: Some(repo.clone()),
            expected_cluster: None,
            managed_service: Some(config.join("init.json")),
        };
        let write = |path: &Path, text: &str| std::fs::write(path, text).unwrap();
        for file in [
            "coordinator.json",
            "config.toml",
            "init.json",
            "cluster.key",
        ] {
            write(&config.join(file), "a");
        }
        write(&spec.executable, "a");
        write(&repo.join(".belt.toml"), "a");
        write(&state.join("coordinator.db"), "a");
        let first = of(&env, &spec);
        assert_eq!(first.len(), 10);
        assert_eq!(
            first.iter().filter(|s| s.is_none()).count(),
            1,
            "no legacy file"
        );
        assert_eq!(of(&env, &spec), first);

        // Written, not replaced: the database stays the same file. A new
        // entry in the state directory is no change of it either.
        write(&state.join("coordinator.db"), "more of it");
        write(&state.join("coordinator.db-wal"), "a");
        assert_eq!(of(&env, &spec), first);

        for changed in [
            config.join("config.toml"),
            config.join("coordinator.json"),
            config.join("init.json"),
            spec.executable.clone(),
            repo.join(".belt.toml"),
        ] {
            let before = of(&env, &spec);
            write(&changed, "written again");
            assert_ne!(of(&env, &spec), before, "{}", changed.display());
        }
        let before = of(&env, &spec);
        write(&home.path().join("next.key"), "a");
        std::fs::rename(home.path().join("next.key"), &spec.cluster_key_path).unwrap();
        assert_ne!(of(&env, &spec), before);
        let before = of(&env, &spec);
        write(&repo.join(".local-ci.toml"), "a");
        assert_ne!(of(&env, &spec), before);
        let before = of(&env, &spec);
        write(&home.path().join("other.db"), "a");
        std::fs::rename(home.path().join("other.db"), state.join("coordinator.db")).unwrap();
        assert_ne!(of(&env, &spec), before);
        for dir in [&state, &worker] {
            let before = of(&env, &spec);
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o750)).unwrap();
            assert_ne!(of(&env, &spec), before, "{}", dir.display());
        }
    }
}
