//! Ports from [portool](https://github.com/t09tanaka/belt-ci/tree/main/crates/portool)'s ledger, so a
//! job whose scripts fall back to a fixed port (`TEST_PORT ?? 4000`) gets one
//! no other worktree uses.

use crate::context::ExecContext;
use anyhow::{bail, Context, Result};
use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

/// portool run inside the host's own process, for a host whose executable is
/// the portool binary a run was given (see [`ExecContext::set_portool_hook`]):
/// the two calls below do what `bin sync --quiet` and `bin release` do when
/// started with `ws` as the working directory and `env` as the whole
/// environment, without starting a process. Without a hook the binary is
/// started, as it always was.
///
/// An implementation must take the environment from `env` alone, never from
/// the process (jobs of one run go through here from several threads, each
/// with its own context), and must not change the process's working
/// directory: `ws` is passed instead.
pub trait PortoolHook: Send + Sync {
    /// `portool sync --quiet` in `ws`: allocate (or keep) the block and write
    /// `ws/.env.portool`. The error is what the command would have printed on
    /// standard error.
    fn sync(&self, env: &BTreeMap<String, String>, ws: &Path) -> std::result::Result<(), String>;

    /// `portool release` in `ws`. The error is what the command would have
    /// printed on standard error. A release that runs past the 5 second bound
    /// is abandoned, not stopped: it may still free the block of `ws` some
    /// seconds later. A host that gives a released path to another job at
    /// once (and syncs it within those seconds) must not use the hook for
    /// release.
    fn release(&self, env: &BTreeMap<String, String>, ws: &Path)
        -> std::result::Result<(), String>;
}

/// How long a release may take before the job stops waiting for it.
const RELEASE_BOUND: Duration = Duration::from_secs(5);

/// Allocate (or keep) the port block of the worktree at `ws` and return what
/// `.env.portool` says (`APP_PORT=…`, `TEST_PORT=…`).
pub fn sync(ctx: &ExecContext, bin: &Path, ws: &Path) -> Result<Vec<(String, String)>> {
    // a copy carries the `.env.portool` of the worktree it was made from
    let file = ws.join(".env.portool");
    let _ = std::fs::remove_file(&file);
    if let Some(hook) = ctx.portool_hook() {
        hook.sync(ctx.env(), ws)
            .map_err(|message| anyhow::anyhow!("portool sync: {}", message.trim()))?;
    } else {
        let out = ctx
            .command(bin)
            .args(["sync", "--quiet"])
            .current_dir(ws)
            .stdin(Stdio::null())
            .output()
            .context("cannot run portool")?;
        if !out.status.success() {
            bail!(
                "portool sync: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
    }
    let text = std::fs::read_to_string(&file).context("portool wrote no .env.portool")?;
    Ok(parse(&text))
}

pub fn parse(text: &str) -> Vec<(String, String)> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter_map(|l| l.split_once('='))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect()
}

/// Give the block back. Run it while the worktree still exists.
pub fn release(ctx: &ExecContext, bin: &Path, ws: &Path) {
    if let Err(error) = release_checked(ctx, bin, ws) {
        eprintln!("local-ci: warning: port release incomplete: {error:#}");
    }
}

pub(crate) fn release_checked(ctx: &ExecContext, bin: &Path, ws: &Path) -> Result<()> {
    release_bounded(ctx, bin, ws, RELEASE_BOUND)
}

fn release_bounded(ctx: &ExecContext, bin: &Path, ws: &Path, bound: Duration) -> Result<()> {
    if let Some(hook) = ctx.portool_hook() {
        return release_in_process(hook, ctx.env(), ws, bound);
    }
    let mut command = ctx.command(bin);
    command.arg("release").current_dir(ws);
    crate::cleanup::bounded_command(ctx, command, bound, false)?;
    Ok(())
}

/// The hook's release, on a thread of its own so a release that cannot
/// finish within `bound` cannot hold the job: the job stops waiting and
/// reports the same deadline error as the child process would. (A process
/// can be killed, a thread cannot; the abandoned one ends on its own, at the
/// latest when portool's own ledger lock wait (10 s) and git calls give up.
/// The job keeps the release as pending, as it does for the child.)
fn release_in_process(
    hook: &Arc<dyn PortoolHook>,
    env: &BTreeMap<String, String>,
    ws: &Path,
    bound: Duration,
) -> Result<()> {
    let (hook, env, ws) = (hook.clone(), env.clone(), ws.to_path_buf());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("portool-release".into())
        .spawn(move || {
            let _ = tx.send(hook.release(&env, &ws));
        })
        .context("start control command")?;
    match rx.recv_timeout(bound) {
        Ok(Ok(())) => Ok(()),
        Ok(Err(message)) => {
            let said = message.trim();
            if said.is_empty() {
                bail!("control command exited unsuccessfully")
            }
            bail!("control command exited unsuccessfully: {said}")
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            bail!("control command deadline exceeded")
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            bail!("control command exited unsuccessfully")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_file() {
        let v = parse("# generated by portool\n# block: 1-5\nAPP_PORT=4100\n\nTEST_PORT = 4101\n");
        assert_eq!(
            v,
            vec![
                ("APP_PORT".into(), "4100".into()),
                ("TEST_PORT".into(), "4101".into())
            ]
        );
    }

    use std::sync::Mutex;

    /// A hook that records its calls and writes `.env.portool` as portool does.
    #[derive(Default)]
    struct Recording {
        calls: Mutex<Vec<String>>,
        sync_error: Option<String>,
        release_error: Option<String>,
        release_delay: Duration,
    }

    impl PortoolHook for Recording {
        fn sync(
            &self,
            env: &BTreeMap<String, String>,
            ws: &Path,
        ) -> std::result::Result<(), String> {
            self.calls.lock().unwrap().push(format!(
                "sync {} HOME={}",
                ws.display(),
                env.get("HOME").map_or("", String::as_str)
            ));
            if let Some(message) = &self.sync_error {
                return Err(message.clone());
            }
            std::fs::write(ws.join(".env.portool"), "# block\nAPP_PORT=4100\n").unwrap();
            Ok(())
        }

        fn release(
            &self,
            _: &BTreeMap<String, String>,
            ws: &Path,
        ) -> std::result::Result<(), String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("release {}", ws.display()));
            std::thread::sleep(self.release_delay);
            self.release_error.clone().map_or(Ok(()), Err)
        }
    }

    fn context(home: &str) -> ExecContext {
        ExecContext::new(BTreeMap::from([("HOME".to_string(), home.to_string())]))
    }

    #[test]
    fn a_hook_runs_sync_without_starting_the_binary_and_the_env_file_is_read_as_before() {
        let ws = tempfile::tempdir().unwrap();
        // a stale file of the worktree this one was copied from
        std::fs::write(ws.path().join(".env.portool"), "APP_PORT=1\n").unwrap();
        let ctx = context("/home/job");
        let hook = Arc::new(Recording::default());
        ctx.set_portool_hook(hook.clone());
        let vars = sync(&ctx, Path::new("/nonexistent/portool"), ws.path()).unwrap();
        assert_eq!(vars, vec![("APP_PORT".to_string(), "4100".to_string())]);
        assert_eq!(
            *hook.calls.lock().unwrap(),
            [format!("sync {} HOME=/home/job", ws.path().display())],
            "the environment is the context's"
        );
    }

    #[test]
    fn a_failed_hook_sync_has_the_error_shape_of_the_binary() {
        let ws = tempfile::tempdir().unwrap();
        let ctx = context("/h");
        ctx.set_portool_hook(Arc::new(Recording {
            sync_error: Some("portool: error: boom\n".into()),
            ..Recording::default()
        }));
        let err = sync(&ctx, Path::new("/nonexistent/portool"), ws.path()).unwrap_err();
        assert_eq!(err.to_string(), "portool sync: portool: error: boom");
    }

    #[test]
    fn without_a_hook_the_binary_is_started_for_sync_and_release() {
        use std::os::unix::fs::PermissionsExt;
        let area = tempfile::tempdir().unwrap();
        let log = area.path().join("calls");
        let bin = area.path().join("portool");
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\necho \"$@\" >> '{}'\n[ \"$1\" = sync ] && echo APP_PORT=4200 > .env.portool\nexit 0\n",
                log.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let ws = tempfile::tempdir().unwrap();
        let ctx = context("/h");
        let vars = sync(&ctx, &bin, ws.path()).unwrap();
        assert_eq!(vars, vec![("APP_PORT".to_string(), "4200".to_string())]);
        release_checked(&ctx, &bin, ws.path()).unwrap();
        assert_eq!(
            std::fs::read_to_string(log).unwrap(),
            "sync --quiet\nrelease\n"
        );
    }

    #[test]
    fn a_hook_release_is_bounded_and_reports_like_the_child_process() {
        let ws = tempfile::tempdir().unwrap();
        let bin = Path::new("/nonexistent/portool");
        let ok = context("/h");
        let hook = Arc::new(Recording::default());
        ok.set_portool_hook(hook.clone());
        release_bounded(&ok, bin, ws.path(), Duration::from_secs(5)).unwrap();
        assert_eq!(
            *hook.calls.lock().unwrap(),
            [format!("release {}", ws.path().display())]
        );

        let failing = context("/h");
        failing.set_portool_hook(Arc::new(Recording {
            release_error: Some("portool: error: locked\n".into()),
            ..Recording::default()
        }));
        let err = release_bounded(&failing, bin, ws.path(), Duration::from_secs(5)).unwrap_err();
        assert_eq!(
            err.to_string(),
            "control command exited unsuccessfully: portool: error: locked"
        );

        let slow = context("/h");
        slow.set_portool_hook(Arc::new(Recording {
            release_delay: Duration::from_secs(30),
            ..Recording::default()
        }));
        let started = std::time::Instant::now();
        let err = release_bounded(&slow, bin, ws.path(), Duration::from_millis(100)).unwrap_err();
        assert_eq!(err.to_string(), "control command deadline exceeded");
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn a_fresh_attempt_keeps_the_hook() {
        let ctx = context("/h");
        assert!(ctx.fresh_attempt().portool_hook().is_none());
        ctx.set_portool_hook(Arc::new(Recording::default()));
        assert!(ctx.fresh_attempt().portool_hook().is_some());
    }
}
