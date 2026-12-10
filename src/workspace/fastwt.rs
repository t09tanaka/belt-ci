//! The `fast-worktree` command (spec 22.5), behind a trait so that everything
//! above it can be tested without the tool, and the real one can be tested
//! where it is installed.

use super::git::Env;
use super::plan::{FwFailure, Tail};
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Make and remove the worktree of an attempt in a canonical clone.
pub trait FastWorktree: Send + Sync {
    /// A worktree at `dest` on the new branch `branch`, starting at the commit
    /// `start`, with the project's dependencies prepared (its
    /// `.fast-worktree.toml`, `post_add` hooks included), less the projects
    /// of the presets in `skip` (`--skip-preset`, spec 22.1): nothing of
    /// those runs.
    fn add(
        &self,
        repo: &Path,
        dest: &Path,
        branch: &str,
        start: &str,
        skip: &[String],
    ) -> Result<(), FwFailure>;
    /// Remove the clean worktree at `path` (`pre_remove` hooks run).
    fn remove(&self, repo: &Path, path: &Path) -> Result<(), FwFailure>;
    /// Release this attempt's port reservation even after a previous cleanup
    /// removed its worktree. Implementations without a port ledger need no work.
    fn release_ports(&self, _repo: &Path, _path: &Path) -> Result<(), FwFailure> {
        Ok(())
    }
}

/// The variable fast-worktree adds to every key of its preparation caches
/// (the pool's and the clones').
const KEY_IDENTITY: &str = "FAST_WORKTREE_KEY_IDENTITY";

/// The presets and the tools each runs with: what goes into the keys of a
/// preset's caches. The `npm` preset takes the package managers too (the
/// Corepack-managed `npm`, `pnpm` and `yarn` are tools of their own); a tool
/// the task does not activate is no part of the key.
pub const PRESET_TOOLS: [(&str, &[&str]); 3] = [
    ("npm", &["node", "npm", "pnpm", "yarn"]),
    ("dart", &["dart", "flutter"]),
    ("bundler", &["ruby"]),
];

/// The variable that carries the identity of one preset's keys (the tool's
/// `FAST_WORKTREE_KEY_IDENTITY_<PRESET>`); when set, empty included, the
/// preset takes it in place of the general identity.
pub fn preset_identity_var(preset: &str) -> String {
    format!("{KEY_IDENTITY}_{}", preset.to_ascii_uppercase())
}

/// `env` without any preset identity: one the worker's own environment
/// happens to carry is nobody's choice and must not reach the cache keys.
pub fn without_preset_identities(env: &mut super::git::Env) {
    env.retain(|name, _| !name.starts_with(&format!("{KEY_IDENTITY}_")));
}

/// The identity of each preset that a preparation skipping `skip` runs:
/// the preset's own, else the general one `general`, never the skip set. A
/// preset is skipped whole, so what the others skip is no part of their
/// keys; the skip set stays in the general identity ([`key_identity`]), for
/// the targets that belong to no preset. Presets already in `env` keep
/// theirs; nothing when nothing is skipped.
fn preset_identities(
    env: &super::git::Env,
    general: Option<&str>,
    skip: &[String],
) -> Vec<(String, String)> {
    if skip.is_empty() {
        return Vec::new();
    }
    PRESET_TOOLS
        .iter()
        .map(|(preset, _)| preset_identity_var(preset))
        .filter(|var| !env.contains_key(var))
        .map(|var| (var, general.unwrap_or_default().to_string()))
        .collect()
}

/// The cache identity of a preparation that skips `skip` (sorted, spec
/// 22.1): the activated toolchains' `identity`, if any, with the skip set,
/// so that what one skip set prepared is never reused for another. `None`
/// (the identity unchanged) when nothing is skipped.
pub fn key_identity(identity: Option<&str>, skip: &[String]) -> Option<String> {
    if skip.is_empty() {
        return None;
    }
    let skipped = format!("skip-preset:{}", skip.join(","));
    Some(match identity.filter(|id| !id.is_empty()) {
        Some(id) => format!("{id}+{skipped}"),
        None => skipped,
    })
}

/// How long one call may run unless the caller says otherwise: a `post_add`
/// hook installing dependencies is the slow part.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15 * 60);

/// How much of a call's output is kept: the end of each stream.
const KEEP_BYTES: usize = 64 * 1024;

/// How long to wait for the output streams to end once the process is gone
/// (a hook's daemon that outlived it may still hold them open).
const DRAIN_GRACE: Duration = Duration::from_secs(2);

/// The installed `fast-worktree`, found on the PATH of `env`.
///
/// `env` is the whole environment the tool and the project's hooks run with
/// (the process's own is never read): the caller, the supervisor, passes what
/// they need, `HOME` and `PATH` always, and `NPM_CONFIG_*`, `PORTOOL_*` and the
/// like for the project's hooks. Without `HOME` or `PATH` a call fails with
/// [`FwFailure::NoEnv`] saying so, instead of a hook failing later for want
/// of it.
#[derive(Debug, Clone)]
pub struct CliFastWorktree {
    env: Env,
    timeout: Duration,
    /// The tool-bin directory of this belt: its `fast-worktree` link is what
    /// runs, by absolute path, and the directory comes first on the `PATH`
    /// of the tool and the project's hooks, so a `portool` or
    /// `fast-worktree` a hook calls is belt's and never a copy installed
    /// elsewhere.
    tool_bin: PathBuf,
}

impl CliFastWorktree {
    /// With [`DEFAULT_TIMEOUT`] per call; `tool_bin` is belt's tool-bin
    /// directory (see `workspace::embedded`).
    pub fn new(env: Env, tool_bin: impl Into<PathBuf>) -> Self {
        Self::with_timeout(env, tool_bin, DEFAULT_TIMEOUT)
    }

    /// With `timeout` per call: past it the tool's whole process group is
    /// killed and the call is [`FwFailure::TimedOut`].
    pub fn with_timeout(env: Env, tool_bin: impl Into<PathBuf>, timeout: Duration) -> Self {
        CliFastWorktree {
            env,
            timeout,
            tool_bin: tool_bin.into(),
        }
    }

    fn run(&self, repo: &Path, args: &[&std::ffi::OsStr]) -> Result<(), FwFailure> {
        self.run_with(repo, args, None, &[])
    }

    fn run_with(
        &self,
        repo: &Path,
        args: &[&std::ffi::OsStr],
        identity: Option<String>,
        presets: &[(String, String)],
    ) -> Result<(), FwFailure> {
        let missing: Vec<String> = ["HOME", "PATH"]
            .into_iter()
            .filter(|k| !self.env.contains_key(*k))
            .map(str::to_string)
            .collect();
        if !missing.is_empty() {
            return Err(FwFailure::NoEnv { missing });
        }
        let path = super::embedded::prepend(&self.tool_bin, &self.env["PATH"])
            .map_err(|stderr| FwFailure::Failed { code: None, stderr })?;
        let mut child = Command::new(self.tool_bin.join("fast-worktree"))
            .args(args)
            .current_dir(repo)
            .env_clear()
            .envs(&self.env)
            .env("PATH", path)
            .envs(identity.map(|id| (KEY_IDENTITY, id)))
            .envs(presets.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .env("GIT_TERMINAL_PROMPT", "0")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // its own group: a timeout kills the hooks it started too
            .process_group(0)
            .spawn()
            .map_err(|e| {
                // (a missing working directory also reads as NotFound)
                if e.kind() == std::io::ErrorKind::NotFound && repo.is_dir() {
                    FwFailure::Missing
                } else {
                    FwFailure::Failed {
                        code: None,
                        stderr: e.to_string(),
                    }
                }
            })?;
        let pgid = child.id() as libc::pid_t;
        let out = drain(child.stdout.take());
        let err = drain(child.stderr.take());
        let started = Instant::now();
        let status = loop {
            match child.try_wait() {
                Ok(Some(s)) => break Some(s),
                Ok(None) if started.elapsed() >= self.timeout => break None,
                Ok(None) => std::thread::sleep(Duration::from_millis(20)),
                Err(e) => {
                    kill_group(pgid);
                    let _ = child.wait();
                    return Err(FwFailure::Failed {
                        code: None,
                        stderr: e.to_string(),
                    });
                }
            }
        };
        if status.is_none() {
            kill_group(pgid);
            let _ = child.wait();
        }
        let report = both(&out.finish(), &err.finish());
        let Some(status) = status else {
            return Err(FwFailure::TimedOut {
                secs: self.timeout.as_secs(),
                stderr: report,
            });
        };
        if status.success() {
            return Ok(());
        }
        Err(FwFailure::Failed {
            code: status.code(),
            stderr: report,
        })
    }
}

/// What fast-worktree printed, for a failure: both streams, stdout first.
/// Its report of a project that failed (`FAILED <dir>:` and the end of
/// the log) is on stdout, while stderr has the warnings of what it ran
/// (a hook's hint, say); keeping only one of them can leave out why it
/// failed.
fn both(out: &str, err: &str) -> String {
    match (out.trim().is_empty(), err.trim().is_empty()) {
        (_, true) => out.to_string(),
        (true, false) => err.to_string(),
        (false, false) => format!("{}\n{}", out.trim_end(), err),
    }
}

fn kill_group(pgid: libc::pid_t) {
    // The guarded helper refuses group 0 (our own) and 1 (init).
    crate::platform::signal_process_group(pgid, libc::SIGKILL);
}

/// A stream being read on its own thread into a [`Tail`].
struct Drain {
    tail: Arc<Mutex<Tail>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

fn drain<R: Read + Send + 'static>(stream: Option<R>) -> Drain {
    let tail = Arc::new(Mutex::new(Tail::new(KEEP_BYTES)));
    let t = tail.clone();
    let thread = stream.map(|mut s| {
        std::thread::spawn(move || {
            let mut buf = [0u8; 8192];
            while let Ok(n) = s.read(&mut buf) {
                if n == 0 {
                    break;
                }
                t.lock().unwrap_or_else(|e| e.into_inner()).push(&buf[..n]);
            }
        })
    });
    Drain { tail, thread }
}

impl Drain {
    /// What was read; waits a little for the stream to end, and leaves the
    /// reader behind if something still holds it open.
    fn finish(self) -> String {
        if let Some(t) = self.thread {
            let until = Instant::now() + DRAIN_GRACE;
            while !t.is_finished() && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        let text = self.tail.lock().unwrap_or_else(|e| e.into_inner()).text();
        text
    }
}

impl FastWorktree for CliFastWorktree {
    fn add(
        &self,
        repo: &Path,
        dest: &Path,
        branch: &str,
        start: &str,
        skip: &[String],
    ) -> Result<(), FwFailure> {
        use std::ffi::OsStr;
        let mut args = vec![
            OsStr::new("add"),
            dest.as_os_str(),
            OsStr::new("-b"),
            OsStr::new(branch),
            OsStr::new(start),
        ];
        for preset in skip {
            args.push(OsStr::new("--skip-preset"));
            args.push(OsStr::new(preset));
        }
        let general = self.env.get(KEY_IDENTITY).map(String::as_str);
        let identity = key_identity(general, skip);
        let presets = preset_identities(&self.env, general.filter(|id| !id.is_empty()), skip);
        self.run_with(repo, &args, identity, &presets)
    }

    fn remove(&self, repo: &Path, path: &Path) -> Result<(), FwFailure> {
        use std::ffi::OsStr;
        self.run(repo, &[OsStr::new("remove"), path.as_os_str()])
    }
    fn release_ports(&self, repo: &Path, path: &Path) -> Result<(), FwFailure> {
        portool::release_removed_in(&portool::Context::from_env(&self.env), repo, path)
            .map(|_| ())
            .map_err(|err| match err {
                portool::Error::UnsupportedRegistryVersion {
                    found, supported, ..
                } => FwFailure::IncompatibleRegistry {
                    message: super::embedded::registry_diagnostic(found, supported),
                },
                err => FwFailure::Failed {
                    code: None,
                    stderr: err.to_string(),
                },
            })
    }
}

#[cfg(test)]
mod tests {
    use super::{key_identity, preset_identities, CliFastWorktree, FastWorktree};
    use crate::workspace::plan::FwFailure;

    /// A failed add reports the project that failed on stdout and a hook's
    /// hint on stderr: the failure keeps both, the report first.
    #[test]
    fn a_failure_keeps_the_report_on_stdout_beside_a_hint_on_stderr() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let bin = temp.path().join("tool-bin");
        std::fs::create_dir(&bin).unwrap();
        let tool = bin.join("fast-worktree");
        std::fs::write(
            &tool,
            "#!/bin/sh\n\
             echo 'worktree added in 0.1s'\n\
             echo 'FAILED .:'\n\
             echo '  npm run prepare failed after clone:'\n\
             echo 'hint: run the setup to install the hook' >&2\n\
             exit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o755)).unwrap();
        let env = [
            ("HOME", temp.path().to_str().unwrap()),
            ("PATH", "/usr/bin:/bin"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let fw = CliFastWorktree::new(env, &bin);
        let failure = fw
            .add(temp.path(), &temp.path().join("wt"), "b", "HEAD", &[])
            .unwrap_err();
        let FwFailure::Failed { code, stderr } = failure else {
            panic!("not a failure: {failure:?}");
        };
        assert_eq!(code, Some(1));
        let report = stderr.find("FAILED .:").expect(&stderr);
        let hint = stderr.find("hint: run the setup").expect(&stderr);
        assert!(report < hint, "{stderr}");
        assert!(stderr.contains("npm run prepare failed"), "{stderr}");
    }

    /// The skip set is part of the preparation cache identity (spec 22.1):
    /// what a preparation that skipped a preset made is never reused for one
    /// that skipped another, and nothing skipped keeps the identity as it was.
    #[test]
    fn the_skip_set_changes_the_cache_identity() {
        let npm = ["npm".to_string()];
        let both = ["dart".to_string(), "npm".to_string()];
        assert_eq!(key_identity(Some("sha256:a"), &[]), None);
        assert_eq!(key_identity(None, &[]), None);
        let a = key_identity(Some("sha256:a"), &npm).unwrap();
        assert_ne!(a, "sha256:a");
        assert!(a.starts_with("sha256:a"), "{a}");
        assert_ne!(Some(a), key_identity(Some("sha256:a"), &both));
        assert_ne!(key_identity(None, &npm), key_identity(None, &both));
        assert_eq!(key_identity(Some(""), &npm), key_identity(None, &npm));
    }

    /// A preset's key identity holds what it runs with and nothing else
    /// (spec 22.1): another preset's skip does not reach it, a skipped
    /// preset's own is not made, and what the environment already says for a
    /// preset stands.
    #[test]
    fn a_skip_stays_out_of_the_identity_of_the_other_presets() {
        let skip = ["dart".to_string()];
        let mut env = super::super::git::Env::new();
        assert!(preset_identities(&env, Some("g"), &[]).is_empty());
        let got: std::collections::BTreeMap<_, _> = preset_identities(&env, Some("g"), &skip)
            .into_iter()
            .collect();
        assert_eq!(got.len(), 3);
        assert_eq!(got["FAST_WORKTREE_KEY_IDENTITY_NPM"], "g");
        assert_eq!(got["FAST_WORKTREE_KEY_IDENTITY_BUNDLER"], "g");
        // no toolchain: the preset has no identity at all
        assert_eq!(preset_identities(&env, None, &skip)[0].1, "");
        env.insert("FAST_WORKTREE_KEY_IDENTITY_NPM".into(), "node=1".into());
        let got = preset_identities(&env, Some("g"), &skip);
        assert_eq!(got.len(), 2);
        assert!(got
            .iter()
            .all(|(k, _)| k != "FAST_WORKTREE_KEY_IDENTITY_NPM"));
    }

    /// The tool receives each preset's identity beside the general one.
    #[test]
    fn the_preset_identities_reach_the_tool() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let bin = temp.path().join("tool-bin");
        std::fs::create_dir(&bin).unwrap();
        let tool = bin.join("fast-worktree");
        std::fs::write(
            &tool,
            "#!/bin/sh\nenv | grep '^FAST_WORKTREE_KEY_IDENTITY' | sort > \"$HOME/seen\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o755)).unwrap();
        let env: super::super::git::Env = [
            ("HOME", temp.path().to_str().unwrap()),
            ("PATH", "/usr/bin:/bin"),
            ("FAST_WORKTREE_KEY_IDENTITY", "g"),
            ("FAST_WORKTREE_KEY_IDENTITY_NPM", "node=1"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let fw = CliFastWorktree::new(env, &bin);
        let skip = ["dart".to_string()];
        let out = fw
            .add(temp.path(), &temp.path().join("wt"), "b", "HEAD", &skip)
            .map(|_| ());
        assert!(out.is_ok(), "{out:?}");
        let seen = std::fs::read_to_string(temp.path().join("seen")).unwrap();
        // the skip is in the general identity only; npm keeps its own, the
        // others take the general one without the skip
        assert_eq!(
            seen,
            "FAST_WORKTREE_KEY_IDENTITY=g+skip-preset:dart\n\
             FAST_WORKTREE_KEY_IDENTITY_BUNDLER=g\n\
             FAST_WORKTREE_KEY_IDENTITY_DART=g\n\
             FAST_WORKTREE_KEY_IDENTITY_NPM=node=1\n"
        );
    }
}
