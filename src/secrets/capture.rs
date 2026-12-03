//! Capturing a run's source together with its secret files (spec 22.3).
//!
//! Which requests may carry secret files:
//!
//! - `Worktree`: the declared globs plus what `.worktreeinclude` matches are
//!   read from the working tree.
//! - `Commit`: the same, read from the original worktree the commit came from
//!   (local-ci's `secret_root`), never from the clean checkout the commit is
//!   captured in.
//! - `Directory`: the declared globs (local-ci separates them from the
//!   snapshot as it does for a worktree). A `.worktreeinclude` that names a
//!   pattern is still refused: its patterns are Git's, and there is no
//!   repository to evaluate them in, so which files it means cannot be told.
//!
//! A CI run carries none of them ([`capture_run_without_secrets`]): its
//! tasks' workspace is the captured source alone, as a GitHub Actions job's
//! is, so the files are left out of the source as well as of the manifest.
//!
//! The store's plaintext bundle (`<store>/secrets/<run>.json`, a path of the
//! run, created by local-ci and never replaced) lives from
//! the moment local-ci writes it until the vault has adopted it. Every error
//! after that moment removes it, a later call for a run whose capture was
//! already bound adopts a copy that is still there, and
//! [`sweep_store_copies`] removes what a crash left (the supervisor calls it
//! at start, S10). One lock ([`SourceStore::lock_secrets`]) covers the
//! capture and the adoption, because the file is named by source and two runs
//! of the same source would otherwise share it.

use super::key::ClusterKey;
use super::plan::{check_declared, merge_specs};
use super::vault::Vault;
use super::worktreeinclude::{declares_patterns, ignored_matches, left_out_paths, preflight};
use crate::error::{ApiError, ErrorCode};
use crate::ids::RunId;
use crate::source::{capture_for_run, CaptureParams, Captured, SourceRequest, SourceStore};
use local_ci::source::SecretSpec;
use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::DirBuilderExt;
use std::path::PathBuf;

/// What decides the secret files of a capture.
pub struct SecretInputs<'a> {
    pub key: &'a ClusterKey,
    /// `[source] secret_files` of the project.
    pub declared: &'a [SecretSpec],
}

fn worktreeinclude_in_directory() -> ApiError {
    ApiError::new(
        ErrorCode::InvalidInput,
        "a directory capture: .worktreeinclude names patterns, which are Git's and cannot be evaluated in a directory that is not a repository; list the files in [source] secret_files, or run from a repository".to_string(),
    )
}

/// Where local-ci writes the plaintext bundle of `run` in `store`.
pub fn run_bundle_path(store: &SourceStore, run: &RunId) -> PathBuf {
    store.root().join("secrets").join(format!("{run}.json"))
}

/// The leftover of a bundle write that was killed: local-ci's temporary file
/// (`.secrets.tmp-*`) holds the secret files in plain.
pub(crate) fn is_bundle_tmp(name: &str) -> bool {
    name.starts_with(".secrets.tmp-")
}

/// `capture_for_run` with secret files: the declared globs plus what
/// `.worktreeinclude` matches (taken from the working tree for a worktree
/// capture, from the original worktree for a commit capture, and for a
/// directory capture the declared globs only), read by local-ci under the
/// cluster key, and the bundle moved into the run's own hold in `vault`.
/// Blocking, like the rest of capture.
pub fn capture_run(
    env: &BTreeMap<String, String>,
    store: &SourceStore,
    vault: &Vault,
    inputs: &SecretInputs<'_>,
    run: &RunId,
    request: &SourceRequest,
    params: &CaptureParams,
) -> Result<Captured, ApiError> {
    let _mutation = store.foreground_guard().map_err(|error| {
        if error.is::<crate::source::retention::ForegroundBusy>() {
            crate::source::classify::api_error_of(&error)
        } else {
            ApiError::new(ErrorCode::Internal, error.to_string())
        }
    })?;
    vault.ensure_run_available(run).map_err(|e| e.to_api())?;
    let (key, declared) = (inputs.key, inputs.declared);
    check_declared(declared).map_err(|l| ApiError::new(ErrorCode::InvalidInput, l.to_string()))?;
    let included = match request {
        SourceRequest::Worktree { dir } | SourceRequest::Commit { dir, .. } => {
            ignored_matches(env, dir).map_err(|e| e.to_api())?
        }
        SourceRequest::Directory { dir } => {
            if declares_patterns(dir).map_err(|e| e.to_api())? {
                return Err(worktreeinclude_in_directory());
            }
            vec![]
        }
    };
    if let SourceRequest::Worktree { dir } | SourceRequest::Commit { dir, .. } = request {
        // fail on a file that cannot be sent before local-ci reads anything
        preflight(env, dir, declared, &included).map_err(|e| e.to_api())?;
    }
    let specs = merge_specs(declared, &included);
    // no secret file, nothing to adopt, nothing to serialize
    let _lock = if specs.is_empty() {
        None
    } else {
        Some(store.lock_secrets().map_err(|e| {
            ApiError::new(ErrorCode::Internal, format!("secret capture lock: {e:#}"))
        })?)
    };
    let copy = run_bundle_path(store, run);
    if !specs.is_empty() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(store.root().join("secrets"))
            .map_err(|e| {
                ApiError::new(ErrorCode::Internal, format!("secret store directory: {e}"))
            })?;
    }
    let params = CaptureParams {
        secret_bundle: (!specs.is_empty()).then(|| copy.clone()),
        secret_files: specs,
        secret_key: key.as_bytes().to_vec(),
        ..params.clone()
    };
    let got = capture_for_run(env, store, run, request, &params)?;
    let entries = &got.manifest.secret_files;
    // a fresh capture hands the path over; a repeated call finds the copy an
    // earlier call could not adopt, if it is still there
    let pending = match &got.secrets {
        Some(path) => Some(path.clone()),
        None if !entries.is_empty() && !vault.has(run) && fs::symlink_metadata(&copy).is_ok() => {
            Some(copy)
        }
        None => None,
    };
    if let Some(path) = pending {
        vault
            .adopt(run, &path, entries, key)
            .map_err(|e| e.to_api())?;
    }
    crate::source::retention::stop_point("adopted");
    Ok(got)
}

/// `capture_for_run` for a CI run: the source alone, with no secret file
/// (spec 22.3). What a capture for a command would take as a secret is left
/// out of the source too, so that it never becomes content: for a worktree
/// capture the files [`left_out_paths`] lists (what the `declared` globs and
/// `.worktreeinclude` select and the capture would otherwise take) are
/// excluded by their exact path, and the capture is refused when one of them
/// appeared after that listing and was taken anyway; a commit capture reads
/// a clean checkout, which has no local file, so none is looked at; a
/// directory capture excludes the declared globs and, as for a command,
/// refuses a `.worktreeinclude` it cannot evaluate. Exclusions are part of
/// neither the manifest nor the run record, so the source is the same as
/// that of a project that declares no secret file. Returns the capture and
/// how many local files were left out (to say so once). Nothing is read
/// from those files, checked or put in the vault.
pub fn capture_run_without_secrets(
    env: &BTreeMap<String, String>,
    store: &SourceStore,
    declared: &[SecretSpec],
    run: &RunId,
    request: &SourceRequest,
    params: &CaptureParams,
) -> Result<(Captured, usize), ApiError> {
    capture_ci_with(env, store, declared, run, request, params, || {})
}

/// [`capture_run_without_secrets`], with `between` called after the listing
/// of the left-out files and before the capture (a test seam).
fn capture_ci_with(
    env: &BTreeMap<String, String>,
    store: &SourceStore,
    declared: &[SecretSpec],
    run: &RunId,
    request: &SourceRequest,
    params: &CaptureParams,
    between: impl FnOnce(),
) -> Result<(Captured, usize), ApiError> {
    let _mutation = store.foreground_guard().map_err(|error| {
        if error.is::<crate::source::retention::ForegroundBusy>() {
            crate::source::classify::api_error_of(&error)
        } else {
            ApiError::new(ErrorCode::Internal, error.to_string())
        }
    })?;
    check_declared(declared).map_err(|l| ApiError::new(ErrorCode::InvalidInput, l.to_string()))?;
    let mut exclude = params.exclude.clone();
    let mut exclude_paths = vec![];
    match request {
        SourceRequest::Worktree { dir } => {
            exclude_paths =
                left_out_paths(env, dir, declared, &params.include).map_err(|e| e.to_api())?;
        }
        SourceRequest::Commit { .. } => {}
        SourceRequest::Directory { dir } => {
            if declares_patterns(dir).map_err(|e| e.to_api())? {
                return Err(worktreeinclude_in_directory());
            }
            exclude.extend(declared.iter().map(|spec| spec.glob.clone()));
        }
    }
    let left_out = exclude_paths.len();
    between();
    let params = CaptureParams {
        exclude,
        exclude_paths,
        secret_files: vec![],
        secret_key: vec![],
        secret_bundle: None,
        ..params.clone()
    };
    let got = capture_for_run(env, store, run, request, &params)?;
    if let SourceRequest::Worktree { dir } = request {
        // A file created after the listing above is in local-ci's own
        // listing and was taken as content: refuse rather than send it.
        let now: std::collections::BTreeSet<Vec<u8>> =
            left_out_paths(env, dir, declared, &params.include)
                .map_err(|e| e.to_api())?
                .into_iter()
                .collect();
        let entries = &got.manifest.object_manifest.entries;
        if let Some(entry) = entries.iter().find(|e| now.contains(&e.path.0)) {
            return Err(ApiError::new(
                ErrorCode::InvalidInput,
                format!(
                    "{} appeared in the worktree while the CI source was captured, and \
                     .worktreeinclude or [source] secret_files selects it: a CI source leaves \
                     such a file out, and this capture took it as content, so it is not run; \
                     run it again",
                    entry.path.display()
                ),
            ));
        }
    }
    Ok((got, left_out))
}

/// Remove the plaintext bundles in the store that no run is going to adopt:
/// every `<store>/secrets/<name>.json` for which `keep(name)` is false (`name`
/// is the run id of a run's own bundle, the source id of a default one), and
/// the `.secrets.tmp-*` files a killed bundle write left. `keep` is true for
/// the runs that were captured but whose bundle is not in the vault yet; a call at supervisor start with such a `keep`
/// (or `|_| false`) is what clears the leftovers of a crash (S10). It takes
/// the same lock as [`capture_run`], so it never removes a bundle that a
/// capture in this or another process is about to adopt. Returns how many
/// were removed.
pub fn sweep_store_copies(
    store: &SourceStore,
    keep: impl Fn(&str) -> bool,
) -> Result<usize, ApiError> {
    let internal = |what: &str, e: &dyn std::fmt::Display| {
        ApiError::new(ErrorCode::Internal, format!("{what}: {e}"))
    };
    let _lock = store
        .lock_secrets()
        .map_err(|e| internal("secret capture lock", &format!("{e:#}")))?;
    let dir = store.root().join("secrets");
    let rd = match fs::read_dir(&dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(internal("secret store directory", &e)),
    };
    let mut removed = 0;
    for entry in rd {
        let entry = entry.map_err(|e| internal("secret store directory", &e))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if is_bundle_tmp(&name) {
            // under the lock of every capture that writes one: not in use
            match fs::remove_file(entry.path()) {
                Ok(()) => removed += 1,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(internal("secret store file", &e)),
            }
            continue;
        }
        let Some(stem) = name.strip_suffix(".json") else {
            continue;
        };
        if keep(stem) {
            continue;
        }
        match fs::remove_file(entry.path()) {
            Ok(()) => removed += 1,
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(internal("secret store file", &e)),
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::secrets::key::ClusterKey;
    use std::path::Path;

    /// A repository whose `.worktreeinclude` names its ignored `.env`, and a
    /// project that declares an untracked `private.env` (not ignored) as a
    /// secret file. Neither local file exists yet.
    struct Repo {
        _root: tempfile::TempDir,
        state: PathBuf,
        dir: PathBuf,
        env: BTreeMap<String, String>,
    }

    fn git(env: &BTreeMap<String, String>, dir: &Path, args: &[&str]) {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .env_clear()
            .envs(env)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    impl Repo {
        fn new() -> Self {
            let root = crate::test_tmp::tempdir().unwrap();
            let (state, dir) = (root.path().join("state"), root.path().join("repo"));
            fs::create_dir(&dir).unwrap();
            let mut env = BTreeMap::new();
            for name in ["PATH", "HOME"] {
                if let Ok(value) = std::env::var(name) {
                    env.insert(name.to_string(), value);
                }
            }
            env.insert("GIT_CONFIG_NOSYSTEM".into(), "1".into());
            git(&env, &dir, &["init", "-q"]);
            fs::write(dir.join("input.txt"), "committed").unwrap();
            fs::write(dir.join(".gitignore"), ".env\n").unwrap();
            fs::write(dir.join(".worktreeinclude"), ".env\n").unwrap();
            git(&env, &dir, &["add", "."]);
            git(
                &env,
                &dir,
                &[
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.invalid",
                    "commit",
                    "-qm",
                    "fixture",
                ],
            );
            Self {
                _root: root,
                state,
                dir,
                env,
            }
        }
        fn local_files(&self) {
            fs::write(self.dir.join(".env"), "TOKEN=local-only").unwrap();
            fs::write(self.dir.join("private.env"), "KEY=local-only").unwrap();
        }
        fn no_local_files(&self) {
            fs::remove_file(self.dir.join(".env")).unwrap();
            fs::remove_file(self.dir.join("private.env")).unwrap();
        }
        fn worktree(&self) -> SourceRequest {
            SourceRequest::Worktree {
                dir: self.dir.clone(),
            }
        }
        fn commit(&self) -> SourceRequest {
            SourceRequest::Commit {
                dir: self.dir.clone(),
                rev: "HEAD".into(),
            }
        }
        /// A CI capture, with `include` naming the ignored `.env` too: being
        /// left out wins over it, as being a secret does for a command.
        fn ci(&self, request: &SourceRequest) -> (Captured, usize) {
            self.ci_of(&RunId::generate(), request, &declared(), || {})
                .unwrap()
        }
        fn ci_of(
            &self,
            run: &RunId,
            request: &SourceRequest,
            declared: &[SecretSpec],
            between: impl FnOnce(),
        ) -> Result<(Captured, usize), ApiError> {
            let store = SourceStore::open(&self.state).unwrap();
            let params = CaptureParams {
                include: vec![".env".into()],
                ..Default::default()
            };
            capture_ci_with(&self.env, &store, declared, run, request, &params, between)
        }
        fn commit_all(&self, message: &str) {
            git(&self.env, &self.dir, &["add", "."]);
            git(
                &self.env,
                &self.dir,
                &[
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.invalid",
                    "commit",
                    "-qm",
                    message,
                ],
            );
        }
    }

    fn declared() -> Vec<SecretSpec> {
        vec![SecretSpec {
            glob: "private.env".into(),
            required: true,
        }]
    }

    fn paths(captured: &Captured) -> Vec<String> {
        let entries = &captured.manifest.object_manifest.entries;
        entries
            .iter()
            .map(|e| String::from_utf8_lossy(&e.path.0).into_owned())
            .collect()
    }

    /// A CI capture of a worktree carries none of the files a command would
    /// carry as secrets, neither as secret files nor as content, says how
    /// many it left out, and is the same source with or without them.
    #[test]
    fn a_ci_worktree_capture_leaves_the_secret_files_out_and_keeps_its_identity() {
        let repo = Repo::new();
        repo.local_files();
        let (with, left_out) = repo.ci(&repo.worktree());
        assert!(with.manifest.secret_files.is_empty());
        assert!(with.secrets.is_none());
        assert_eq!(left_out, 2);
        let content = paths(&with);
        assert!(content.contains(&"input.txt".to_string()), "{content:?}");
        for left in [".env", "private.env"] {
            assert!(!content.contains(&left.to_string()), "{content:?}");
        }
        repo.no_local_files();
        let (without, left_out) = repo.ci(&repo.worktree());
        assert_eq!(left_out, 0);
        assert_eq!(with.manifest.source_id, without.manifest.source_id);
        assert_eq!(
            with.manifest.manifest_digest,
            without.manifest.manifest_digest
        );
    }

    /// `--snapshot commit` is the same: no secret file, the same source
    /// whether the original worktree has the local files or not, and no
    /// local file is counted as left out (a commit never had them).
    #[test]
    fn a_ci_commit_capture_has_no_secret_files_and_keeps_its_identity() {
        let repo = Repo::new();
        repo.local_files();
        let (with, left_out) = repo.ci(&repo.commit());
        assert!(with.manifest.secret_files.is_empty());
        assert_eq!(left_out, 0);
        repo.no_local_files();
        let (without, left_out) = repo.ci(&repo.commit());
        assert_eq!(left_out, 0);
        assert_eq!(with.manifest.source_id, without.manifest.source_id);
    }

    /// A left-out file is excluded by its exact path: a name with `\` or a
    /// glob character is not a pattern, so the file itself is left out and a
    /// tracked file it would match as a glob stays.
    #[test]
    fn left_out_files_are_excluded_by_their_exact_path() {
        let repo = Repo::new();
        fs::write(repo.dir.join("ab.pem"), "tracked").unwrap();
        repo.commit_all("pem");
        for name in ["a\\b.pem", "end\\", "[x]*.pem"] {
            fs::write(repo.dir.join(name), "local").unwrap();
        }
        let declared = [
            SecretSpec {
                glob: "*.pem".into(),
                required: false,
            },
            SecretSpec {
                glob: "end*".into(),
                required: false,
            },
        ];
        let (got, left_out) = repo
            .ci_of(&RunId::generate(), &repo.worktree(), &declared, || {})
            .unwrap();
        assert_eq!(left_out, 3);
        let content = paths(&got);
        assert!(content.contains(&"ab.pem".to_string()), "{content:?}");
        for left in ["a\\b.pem", "end\\", "[x]*.pem"] {
            assert!(!content.contains(&left.to_string()), "{content:?}");
        }
    }

    /// A declared file that appears after the left-out files were listed is
    /// in local-ci's own listing: the capture is refused, naming it, instead
    /// of sending it as content.
    #[test]
    fn a_secret_file_that_appears_during_the_capture_refuses_it() {
        let repo = Repo::new();
        let error = repo
            .ci_of(&RunId::generate(), &repo.worktree(), &declared(), || {
                fs::write(repo.dir.join("private.env"), "KEY=late").unwrap();
            })
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidInput);
        assert!(error.message.contains("private.env"), "{}", error.message);
    }

    /// Only what the capture would take is left out: an ignored file that
    /// `.worktreeinclude` names and `[source] include` does not is neither
    /// counted nor taken. The exclusions are not part of the run record, so
    /// the same run captured again after the local files changed is the
    /// same source, not a conflict.
    #[test]
    fn only_what_the_capture_would_take_is_left_out_and_the_run_record_has_none() {
        let repo = Repo::new();
        fs::write(repo.dir.join(".gitignore"), ".env\nother.local\n").unwrap();
        fs::write(repo.dir.join(".worktreeinclude"), ".env\nother.local\n").unwrap();
        repo.local_files();
        fs::write(repo.dir.join("other.local"), "x").unwrap();
        let run = RunId::generate();
        let (first, left_out) = repo
            .ci_of(&run, &repo.worktree(), &declared(), || {})
            .unwrap();
        assert_eq!(left_out, 2);
        assert!(!paths(&first).contains(&"other.local".to_string()));
        repo.no_local_files();
        let (again, left_out) = repo
            .ci_of(&run, &repo.worktree(), &declared(), || {})
            .unwrap();
        assert_eq!(left_out, 0);
        assert_eq!(first.manifest.source_id, again.manifest.source_id);
    }

    /// The limits on declared globs hold for a CI capture too.
    #[test]
    fn a_ci_capture_checks_the_declared_globs() {
        let repo = Repo::new();
        let too_many: Vec<SecretSpec> = (0..=crate::secrets::plan::MAX_DECLARED_GLOBS)
            .map(|i| SecretSpec {
                glob: format!("f{i}.env"),
                required: false,
            })
            .collect();
        let error = repo
            .ci_of(&RunId::generate(), &repo.commit(), &too_many, || {})
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidInput);
    }

    /// A command's capture of the same worktree still carries both files as
    /// secret files.
    #[test]
    fn a_command_capture_still_carries_the_secret_files() {
        let repo = Repo::new();
        repo.local_files();
        let store = SourceStore::open(&repo.state).unwrap();
        let vault = Vault::open(&repo.state).unwrap();
        let key = ClusterKey::from_bytes(vec![7; 32]).unwrap();
        let got = capture_run(
            &repo.env,
            &store,
            &vault,
            &SecretInputs {
                key: &key,
                declared: &declared(),
            },
            &RunId::generate(),
            &repo.worktree(),
            &CaptureParams::default(),
        )
        .unwrap();
        let secrets: Vec<String> = got
            .manifest
            .secret_files
            .iter()
            .map(|s| String::from_utf8_lossy(&s.path.0).into_owned())
            .collect();
        assert_eq!(secrets, [".env", "private.env"]);
        assert!(!paths(&got).contains(&"private.env".to_string()));
    }
}
