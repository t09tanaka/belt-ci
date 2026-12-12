//! Parent-side `workers add|start|stop|drain|resume`. Every remote step is one
//! fixed `ssh` command built from constants and validated, quoted values; the
//! worker name, paths and the cluster key never enter a shell string (the key
//! travels on ssh stdin). An unreachable or silent worker is an error, never
//! "stopped". No ssh agent forwarding, no copy of any ssh private key.
use super::bootstrap::Spec;
use super::worker_service::{self, InstallRequest, Status};
use crate::toolchain::envdiff::{self, EnvReport, Item};
use crate::toolchain::envsync::{self, Blocked, InstallStep};
use crate::{
    cli::WorkersSub,
    config::{paths::user_config_path, worker_names::AddTarget},
    error::{ApiError, ErrorCode},
    ids::{ClusterId, WorkerId},
    protocol::ssh::{quote, ssh_argv, ssh_exec_argv, RemoteCommand, SshTarget},
};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const OUTPUT_LIMIT: usize = 1 << 20;
/// How long `stop` waits for accepted work before giving up (the worker stays drained).
pub const STOP_WAIT_SECS: u64 = 600;
const STAGING: &str = "$HOME/.belt-bootstrap";

#[derive(Debug)]
pub struct RemoteOutput {
    pub code: Option<i32>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// One remote shell command with stdin. A test double stands in for `ssh`.
pub trait Remote {
    fn run(
        &mut self,
        target: &SshTarget,
        shell: &str,
        stdin: &[u8],
        timeout: Duration,
    ) -> Result<RemoteOutput, String>;

    /// Like `run`, with the content of `file` as stdin. `compressed` sends it
    /// gzip-compressed (the shell string then has to expect that); only a
    /// remote that answers `can_compress` is asked to. The default reads the
    /// whole file and calls `run`, so a double needs nothing more.
    fn run_file(
        &mut self,
        target: &SshTarget,
        shell: &str,
        file: &Path,
        compressed: bool,
        timeout: Duration,
    ) -> Result<RemoteOutput, String> {
        if compressed {
            return Err("this remote cannot send a compressed file".into());
        }
        let bytes = std::fs::read(file).map_err(|e| format!("{}: {e}", file.display()))?;
        self.run(target, shell, &bytes, timeout)
    }

    /// Whether `run_file` can send a file compressed (a local `gzip`).
    fn can_compress(&mut self) -> bool {
        false
    }

    /// Read the additive inspect fact before stopping. Older implementations
    /// cannot establish that stopping is safe.
    fn own_runs_active(
        &mut self,
        _target: &SshTarget,
        _binary: &str,
        _spec: &Spec,
        _name: &str,
    ) -> Result<Option<bool>, String> {
        Ok(None)
    }

    /// Another handle that can run commands at the same time as this one, or
    /// `None` when this remote cannot (the work is then done one command at
    /// a time). `ssh` can: every call is its own process.
    fn split(&self) -> Option<Box<dyn Remote + Send>> {
        None
    }

    /// The parent's operating system, as `std::env::consts::OS` names it. A
    /// test double can answer for another one so a test never depends on the
    /// machine it runs on.
    fn parent_os(&self) -> &str {
        std::env::consts::OS
    }

    /// The parent's architecture, as `std::env::consts::ARCH` names it.
    fn parent_arch(&self) -> &str {
        std::env::consts::ARCH
    }

    /// Run the worker bridge exactly as the resident will (`binary worker
    /// --stdio` over ssh), complete one `hello`, and report who answered.
    /// A probe hello carries a throwaway coordinator identity and persists
    /// nothing on the worker.
    fn bridge_hello(
        &mut self,
        target: &SshTarget,
        binary: &str,
        cluster: &ClusterId,
    ) -> Result<(ClusterId, WorkerId), String>;

    /// The same probe, requiring exactly `required` instead of what this
    /// build requires, and reporting the features that were agreed. A double
    /// that does not model features answers as `bridge_hello` does.
    fn bridge_hello_with(
        &mut self,
        target: &SshTarget,
        binary: &str,
        cluster: &ClusterId,
        required: &[String],
    ) -> Result<BridgeHello, String> {
        let _ = required;
        let (cluster, worker) = self.bridge_hello(target, binary, cluster)?;
        Ok(BridgeHello {
            cluster,
            worker,
            features: Vec::new(),
        })
    }
}

/// Who answered a probe `hello`, and the features agreed with them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeHello {
    pub cluster: ClusterId,
    pub worker: WorkerId,
    pub features: Vec<String>,
}

/// What `workers upgrade` learns about the coordinator resident before it
/// changes anything.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResidentBuild {
    /// No resident runs; the next one starts from this binary.
    NotRunning,
    Running {
        binary_sha256: String,
        features: Vec<String>,
        required_features: Vec<String>,
    },
    /// A resident runs but did not say which build it is (one older than the
    /// question, or one that failed to answer).
    Unknown { reason: String },
}

const HELLO_TIMEOUT: Duration = Duration::from_secs(30);

/// One `hello` over an already open transport. `required`: the features the
/// worker must agree to; `None` requires what this build requires.
pub(crate) async fn hello_on(
    io: crate::protocol::Io,
    cluster: &ClusterId,
    key: crate::secrets::key::ClusterKey,
    required: Option<&[String]>,
) -> Result<BridgeHello, String> {
    // A probe proves the group key like any connection, names no
    // coordinator, and is told who answers; the worker records nothing.
    let mut config = crate::protocol::ClientConfig::probe(cluster.clone(), key);
    let connected = tokio::time::timeout(HELLO_TIMEOUT, async {
        match required {
            None => crate::protocol::connect(io, config).await,
            Some(required) => {
                config.required_features = required.to_vec();
                crate::protocol::connect_requiring(io, config).await
            }
        }
    })
    .await
    .map_err(|_| "the worker bridge did not answer hello in time".to_string())?
    .map_err(|e| match e.group_refusal() {
        Some(reason) => format!(
            "the worker bridge refused hello: {}",
            super::group::refusal_code(reason)
        ),
        None => format!("the worker bridge refused hello: {e}"),
    })?;
    Ok(BridgeHello {
        cluster: connected.cluster_id,
        worker: connected.worker.worker_id,
        features: connected.negotiated.features,
    })
}

/// `hello` through a child process. The child is this function's own `Child`:
/// it is killed and reaped by handle, never by an inferred pid.
async fn hello_through(
    argv: &[String],
    cluster: &ClusterId,
    key: crate::secrets::key::ClusterKey,
    required: Option<&[String]>,
) -> Result<BridgeHello, String> {
    let transport = crate::protocol::transport::spawn_child_piped_stderr(argv)
        .map_err(|e| format!("ssh could not be started: {e}"))?;
    let mut child = transport.child;
    drop(child.stderr.take());
    let answer = hello_on(transport.io, cluster, key, required).await;
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
    answer
}

/// The real remote. `key_path` is this member's group key: a probe of a
/// worker bridge proves it.
pub struct SshRemote {
    pub key_path: std::path::PathBuf,
    /// Whether a local `gzip` runs; asked once.
    local_gzip: std::sync::OnceLock<bool>,
}

impl SshRemote {
    pub fn new(key_path: &Path) -> Self {
        SshRemote {
            key_path: key_path.to_path_buf(),
            local_gzip: std::sync::OnceLock::new(),
        }
    }
}
fn stopped_bridge(code: Option<i32>, stderr: &[u8]) -> bool {
    code == Some(ErrorCode::NotFound.exit_code())
        && String::from_utf8_lossy(stderr)
            .lines()
            .any(|line| line.starts_with("error: worker agent is not running (cannot connect to "))
}

impl Remote for SshRemote {
    fn own_runs_active(
        &mut self,
        target: &SshTarget,
        binary: &str,
        spec: &Spec,
        name: &str,
    ) -> Result<Option<bool>, String> {
        let store = crate::storage::CoordinatorStore::open_read_only(&spec.state_dir)
            .map_err(|e| e.to_string())?;
        let membership = crate::protocol::Membership::load(spec.worker_id.clone(), &self.key_path)
            .map_err(|e| e.to_string())?;
        let config = crate::protocol::ClientConfig::new(
            store.cluster_id().clone(),
            store.coordinator_id().clone(),
            store.epoch(),
            membership,
        );
        let command = RemoteCommand::worker_stdio(binary).map_err(|e| e.to_string())?;
        let argv = ssh_argv(target, &command);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?
            .block_on(async {
                let transport = crate::protocol::transport::spawn_child_piped_stderr(&argv)
                    .map_err(|e| e.to_string())?;
                let mut child = transport.child;
                let stderr = child.stderr.take().expect("piped stderr");
                let mut stderr = tokio::spawn(async move {
                    use tokio::io::AsyncReadExt;
                    let mut bytes = Vec::new();
                    let _ = stderr.take(8192).read_to_end(&mut bytes).await;
                    bytes
                });
                let answer = tokio::time::timeout(HELLO_TIMEOUT, async {
                    let connected = crate::protocol::connect(transport.io, config)
                        .await
                        .map_err(|e| e.to_string())?;
                    let response = connected
                        .client
                        .call(
                            crate::wire::Request::Inspect(crate::wire::InspectRequest {
                                preparation_observations: None,
                                schema_version: crate::wire::SchemaVersion::CURRENT,
                                request_id: crate::ids::RequestId::generate(),
                            }),
                            HELLO_TIMEOUT,
                        )
                        .await
                        .map_err(|e| e.to_string())?;
                    match response {
                        crate::wire::Response::Inspect(report)
                            if report.worker_id == connected.worker.worker_id =>
                        {
                            Ok((report.worker_id, report.own_runs_active))
                        }
                        _ => Err("worker did not answer inspect".into()),
                    }
                })
                .await
                .map_err(|_| "worker inspect timed out".to_string())
                .and_then(|r| r);
                if answer.is_err() {
                    if let Ok(Ok(status)) =
                        tokio::time::timeout(Duration::from_secs(5), child.wait()).await
                    {
                        if let Ok(Ok(bytes)) =
                            tokio::time::timeout(Duration::from_secs(1), &mut stderr).await
                        {
                            if stopped_bridge(status.code(), &bytes) {
                                return Ok(Some(false));
                            }
                        }
                    }
                }
                stderr.abort();
                let _ = child.start_kill();
                let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
                let (worker, active) = answer?;
                // The target name is checked by the caller's registration as well
                // as the lifecycle reply, before any stop is sent.
                if worker.as_str() != name {
                    return Err("inspect answered for a different worker".into());
                }
                Ok(active)
            })
    }

    fn split(&self) -> Option<Box<dyn Remote + Send>> {
        Some(Box::new(SshRemote::new(&self.key_path)))
    }

    fn run(
        &mut self,
        target: &SshTarget,
        shell: &str,
        stdin: &[u8],
        timeout: Duration,
    ) -> Result<RemoteOutput, String> {
        // Small inputs only (a large one is a file: `run_file`). The writer
        // owns its copy, so a timeout need not wait for it.
        let payload = stdin.to_vec();
        run_feeding(&ssh_exec_argv(target, shell), timeout, move |mut input| {
            let _ = input.write_all(&payload);
            Ok(())
        })
    }

    fn run_file(
        &mut self,
        target: &SshTarget,
        shell: &str,
        file: &Path,
        compressed: bool,
        timeout: Duration,
    ) -> Result<RemoteOutput, String> {
        let source = std::fs::File::open(file).map_err(|e| format!("{}: {e}", file.display()))?;
        let argv = ssh_exec_argv(target, shell);
        if compressed {
            run_feeding(&argv, timeout, gzip_feeder(source))
        } else {
            run_feeding(&argv, timeout, file_feeder(source))
        }
    }

    fn can_compress(&mut self) -> bool {
        *self.local_gzip.get_or_init(|| {
            Command::new("gzip")
                .arg("--version")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|status| status.success())
        })
    }

    fn bridge_hello(
        &mut self,
        target: &SshTarget,
        binary: &str,
        cluster: &ClusterId,
    ) -> Result<(ClusterId, WorkerId), String> {
        ssh_hello(&self.key_path, target, binary, cluster, None)
            .map(|hello| (hello.cluster, hello.worker))
    }

    fn bridge_hello_with(
        &mut self,
        target: &SshTarget,
        binary: &str,
        cluster: &ClusterId,
        required: &[String],
    ) -> Result<BridgeHello, String> {
        ssh_hello(&self.key_path, target, binary, cluster, Some(required))
    }
}

/// One command (`ssh`) whose stdin is written by `feed` on its own thread. A
/// `feed` that returns an error (its source failed) turns an otherwise
/// finished command into that error; it ignores write errors itself, because
/// a closed pipe means ssh ended and its own status says why.
fn run_feeding<F>(argv: &[String], timeout: Duration, feed: F) -> Result<RemoteOutput, String>
where
    F: FnOnce(std::process::ChildStdin) -> Result<(), String> + Send + 'static,
{
    let mut child = Command::new(&argv[0])
        .args(&argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("ssh could not be started: {e}"))?;
    let input = child.stdin.take().ok_or("ssh stdin unavailable")?;
    // The writer is joined only once ssh has ended by itself: after a
    // timeout it is left to end when its write fails, so a process that
    // still holds the pipe's other end cannot hold the timeout up.
    let writer = std::thread::spawn(move || feed(input));
    {
        let read = |mut pipe: Box<dyn Read + Send>| {
            std::thread::spawn(move || {
                let mut out = Vec::new();
                let mut buffer = [0u8; 8192];
                while let Ok(n) = pipe.read(&mut buffer) {
                    if n == 0 {
                        break;
                    }
                    if out.len() + n <= OUTPUT_LIMIT {
                        out.extend_from_slice(&buffer[..n]);
                    }
                }
                out
            })
        };
        let stdout = read(Box::new(
            child.stdout.take().ok_or("ssh stdout unavailable")?,
        ));
        let stderr = read(Box::new(
            child.stderr.take().ok_or("ssh stderr unavailable")?,
        ));
        let deadline = Instant::now() + timeout;
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                Ok(None) => {
                    // This Child is the process we spawned, never an inferred pid.
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err("ssh timed out; the remote outcome is unknown".into());
                }
                Err(_) => return Err("ssh wait failed".into()),
            }
        };
        writer.join().unwrap_or(Ok(()))?;
        Ok(RemoteOutput {
            code: status.code(),
            stdout: stdout.join().unwrap_or_default(),
            stderr: stderr.join().unwrap_or_default(),
        })
    }
}

/// Streams `source` into a command's stdin; the file is never held whole.
fn file_feeder(
    mut source: std::fs::File,
) -> impl FnOnce(std::process::ChildStdin) -> Result<(), String> + Send {
    move |mut input| {
        let _ = std::io::copy(&mut source, &mut input);
        Ok(())
    }
}

/// Streams `source` through a local `gzip -1 -c` into a command's stdin. A
/// `gzip` that fails is an error, never a quietly shortened stream. `gzip` is
/// started only once the command is running, and always waited for.
fn gzip_feeder(
    source: std::fs::File,
) -> impl FnOnce(std::process::ChildStdin) -> Result<(), String> + Send {
    move |mut input: std::process::ChildStdin| {
        let mut gzip = Command::new("gzip")
            .args(["-1", "-c"])
            .stdin(Stdio::from(source))
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| format!("gzip could not be started: {e}"))?;
        let Some(mut packed) = gzip.stdout.take() else {
            let _ = gzip.kill();
            let _ = gzip.wait();
            return Err("gzip stdout unavailable".into());
        };
        // A failed write means the command is gone: its own status says why.
        if std::io::copy(&mut packed, &mut input).is_err() {
            let _ = gzip.kill();
            let _ = gzip.wait();
            return Ok(());
        }
        drop(input);
        match gzip.wait() {
            Ok(status) if status.success() => Ok(()),
            Ok(status) => Err(format!(
                "the local gzip failed ({status}); the binary was not sent whole"
            )),
            Err(e) => Err(format!("the local gzip could not be waited for: {e}")),
        }
    }
}

fn ssh_hello(
    key_path: &Path,
    target: &SshTarget,
    binary: &str,
    cluster: &ClusterId,
    required: Option<&[String]>,
) -> Result<BridgeHello, String> {
    let key = crate::secrets::key::load(key_path)
        .map_err(|e| format!("the group key cannot be read: {e}"))?;
    let command = RemoteCommand::worker_stdio(binary).map_err(|e| e.to_string())?;
    let argv = ssh_argv(target, &command);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?
        .block_on(hello_through(&argv, cluster, key, required))
}

impl Remote for Box<dyn Remote + Send> {
    fn run(
        &mut self,
        target: &SshTarget,
        shell: &str,
        stdin: &[u8],
        timeout: Duration,
    ) -> Result<RemoteOutput, String> {
        (**self).run(target, shell, stdin, timeout)
    }
    fn run_file(
        &mut self,
        target: &SshTarget,
        shell: &str,
        file: &Path,
        compressed: bool,
        timeout: Duration,
    ) -> Result<RemoteOutput, String> {
        (**self).run_file(target, shell, file, compressed, timeout)
    }
    fn can_compress(&mut self) -> bool {
        (**self).can_compress()
    }
    fn own_runs_active(
        &mut self,
        target: &SshTarget,
        binary: &str,
        spec: &Spec,
        name: &str,
    ) -> Result<Option<bool>, String> {
        (**self).own_runs_active(target, binary, spec, name)
    }
    fn split(&self) -> Option<Box<dyn Remote + Send>> {
        (**self).split()
    }
    fn parent_os(&self) -> &str {
        (**self).parent_os()
    }
    fn bridge_hello(
        &mut self,
        target: &SshTarget,
        binary: &str,
        cluster: &ClusterId,
    ) -> Result<(ClusterId, WorkerId), String> {
        (**self).bridge_hello(target, binary, cluster)
    }
    fn bridge_hello_with(
        &mut self,
        target: &SshTarget,
        binary: &str,
        cluster: &ClusterId,
        required: &[String],
    ) -> Result<BridgeHello, String> {
        (**self).bridge_hello_with(target, binary, cluster, required)
    }
}

/// The most workers asked at the same time. Each is an `ssh` process.
pub const MAX_PARALLEL_WORKERS: usize = 8;

/// `job` for every item, in the order of `items`, at most
/// `MAX_PARALLEL_WORKERS` at a time, each on its own handle of `remote`.
/// A remote that cannot split, and a single item, run one after the other on
/// `remote` itself. The results keep the order of the items, so what is
/// printed does not depend on which worker answered first.
pub fn fan_out<T: Send, R: Send>(
    remote: &mut dyn Remote,
    items: Vec<T>,
    job: &(dyn Fn(&mut dyn Remote, T) -> R + Sync),
) -> Vec<R> {
    if items.len() < 2 || remote.split().is_none() {
        return items.into_iter().map(|item| job(remote, item)).collect();
    }
    let mut out = Vec::with_capacity(items.len());
    let mut rest = items.into_iter().peekable();
    while rest.peek().is_some() {
        let batch: Vec<(T, Box<dyn Remote + Send>)> = rest
            .by_ref()
            .take(MAX_PARALLEL_WORKERS)
            .map(|item| {
                (
                    item,
                    remote.split().expect("a remote that split once splits"),
                )
            })
            .collect();
        std::thread::scope(|scope| {
            let running: Vec<_> = batch
                .into_iter()
                .map(|(item, mut handle)| scope.spawn(move || job(&mut *handle, item)))
                .collect();
            for one in running {
                match one.join() {
                    Ok(result) => out.push(result),
                    Err(panic) => std::panic::resume_unwind(panic),
                }
            }
        });
    }
    out
}

/// `first` and `second` at the same time when `remote` can split, else one
/// after the other (`first` first).
pub fn both<A: Send, B: Send>(
    remote: &mut dyn Remote,
    first: impl FnOnce(&mut dyn Remote) -> A + Send,
    second: impl FnOnce(&mut dyn Remote) -> B + Send,
) -> (A, B) {
    let Some(mut handle) = remote.split() else {
        let a = first(remote);
        return (a, second(remote));
    };
    std::thread::scope(|scope| {
        let other = scope.spawn(move || second(&mut *handle));
        let a = first(remote);
        match other.join() {
            Ok(b) => (a, b),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lifecycle {
    Start,
    Stop {
        cancel_running: bool,
        all_submitters: bool,
    },
    Drain,
    Resume,
    /// Recapture the service's `PATH` from the login shell and restart.
    RefreshEnv,
}
impl Lifecycle {
    fn action(self) -> &'static str {
        match self {
            Lifecycle::Start => "start",
            Lifecycle::Stop { .. } => "stop",
            Lifecycle::Drain => "drain",
            Lifecycle::Resume => "resume",
            Lifecycle::RefreshEnv => "refresh-env",
        }
    }
}

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError::new(ErrorCode::InvalidInput, message)
}

/// The shell string for a helper action. With the registered absolute binary
/// (the worker's own installed copy, independent of ssh's PATH and of this
/// parent's version) it is that binary. A registration without one keeps the
/// older lookup: the staged binary of this exact build, else whatever
/// `belt` the login PATH provides. Only constants, a hex digest
/// and quoted words appear.
pub fn helper_command(
    binary: Option<&str>,
    digest: &str,
    lifecycle: Lifecycle,
    wait_secs: u64,
    submitter: Option<&crate::ids::CoordinatorId>,
) -> String {
    let mut words = vec![
        quote("worker-service"),
        quote(lifecycle.action()),
        quote("--wait-secs"),
        quote(&wait_secs.to_string()),
    ];
    if let Lifecycle::Stop {
        cancel_running,
        all_submitters,
    } = lifecycle
    {
        if cancel_running {
            words.push(quote("--cancel-running"));
        }
        if all_submitters {
            words.push(quote("--all-submitters"));
        }
        if let Some(id) = submitter {
            words.push(quote("--submitter"));
            words.push(quote(id.as_str()));
        }
    }
    launch(binary, digest, &words.join(" "))
}

/// `exec` of the worker's own binary (or the staged one) with fixed `words`.
fn launch(binary: Option<&str>, digest: &str, words: &str) -> String {
    if let Some(binary) = binary {
        return format!("exec {} {words}", quote(binary));
    }
    format!(
        "b=\"{STAGING}/belt-{digest}\"; if [ -x \"$b\" ]; then exec \"$b\" {words}; else exec {} {words}; fi",
        quote("belt")
    )
}

/// The shell string asking a worker's binary for its environment report.
pub fn env_command(binary: Option<&str>, digest: &str) -> String {
    launch(
        binary,
        digest,
        &format!("{} {}", quote("worker-service"), quote("env")),
    )
}

/// Receive the binary into a `.part` file and publish it only when its
/// SHA-256 is the expected digest; a short or damaged transfer is removed.
/// `compressed`: stdin is gzip output, unpacked into the file by `gzip`
/// itself (a shell pipe cannot tell a failed `gzip` from a finished one).
/// The digest is always of the unpacked bytes.
fn stage_command(digest: &str, compressed: bool) -> String {
    let receive = if compressed {
        "gzip -dc > \"$p\" || { rm -f \"$p\"; echo 'staged binary could not be unpacked' >&2; exit 4; }"
    } else {
        "cat > \"$p\""
    };
    format!(
        "set -eu; umask 077; {SHA256}; d=\"{STAGING}\"; mkdir -p \"$d\"; p=\"$d/belt-{digest}.part\"; {receive}; chmod 700 \"$p\"; got=$(sha \"$p\"); if [ \"$got\" != \"{digest}\" ]; then rm -f \"$p\"; echo 'staged binary digest mismatch' >&2; exit 3; fi; mv \"$p\" \"$d/belt-{digest}\""
    )
}

/// What the combined command prints, alone on a line, right after the staged
/// binary was published: without it staging failed, with it whatever follows
/// is the staged binary's `--version`.
const STAGED_MARKER: &str = "belt-staged-published";

/// Stage the binary and ask the staged copy for its version in the same ssh
/// connection.
fn stage_and_version_command(digest: &str, compressed: bool) -> String {
    format!(
        "{}; echo '{STAGED_MARKER}'; {}",
        stage_command(digest, compressed),
        version_command(digest)
    )
}

/// The SHA-256 of a file with whichever tool the host has: `sha256sum` on
/// Linux, `shasum` on macOS.
const SHA256: &str = "sha() { if command -v sha256sum >/dev/null 2>&1; then sha256sum \"$1\"; else shasum -a 256 \"$1\"; fi | cut -d' ' -f1; }";

/// What the staged binary says its version is. Nothing on the host changes.
fn version_command(digest: &str) -> String {
    format!("exec \"{STAGING}/belt-{digest}\" --version")
}

/// Remove a staged binary that must not be used.
fn unstage_command(digest: &str) -> String {
    format!("rm -f \"{STAGING}/belt-{digest}\"")
}

/// What this parent prints for `--version`: what a binary sent to a worker
/// must print too.
fn own_version() -> String {
    <crate::cli::Cli as clap::CommandFactory>::command().render_version()
}

const EPHEMERAL_NO_SERVICE: &str = "an ephemeral worker has no service: it is started on its own host with `worker --ephemeral` and is never installed, upgraded, started, stopped, drained or resumed from the parent";

/// `staged` only for an executable whose content is the expected digest;
/// the last line says whether the host has `gzip`.
fn probe_command(digest: &str) -> String {
    format!(
        "uname -s; uname -m; {SHA256}; f=\"{STAGING}/belt-{digest}\"; if [ -x \"$f\" ] && [ \"$(sha \"$f\")\" = \"{digest}\" ]; then echo staged; else echo absent; fi; if command -v gzip >/dev/null 2>&1; then echo gzip; else echo nogzip; fi"
    )
}

fn install_command(digest: &str) -> String {
    format!("exec \"{STAGING}/belt-{digest}\" worker-service install")
}

#[cfg(test)]
fn local_arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        other => other,
    }
}

/// Parse the helper's single JSON line. A remote that printed nothing usable
/// is an error even when ssh reported success.
fn parse_reply(output: &RemoteOutput) -> Result<Status, ApiError> {
    if output.code == Some(255) {
        return Err(ApiError::new(
            ErrorCode::CommunicationUnknown,
            format!(
                "the worker could not be reached over ssh; nothing was confirmed{}",
                target::shown_stderr(&output.stderr)
            ),
        ));
    }
    let line = output
        .stdout
        .split(|b| *b == b'\n')
        .rfind(|l| !l.is_empty())
        .ok_or_else(|| {
            ApiError::new(
                ErrorCode::CommunicationUnknown,
                format!(
                    "the worker helper gave no answer (exit {:?}); the outcome is unknown{}",
                    output.code,
                    target::shown_stderr(&output.stderr)
                ),
            )
        })?;
    let value: serde_json::Value = serde_json::from_slice(line).map_err(|e| {
        ApiError::new(
            ErrorCode::CommunicationUnknown,
            format!(
                "the worker helper answer was unreadable ({e}); the outcome is unknown{}",
                target::shown_stderr(&output.stderr)
            ),
        )
    })?;
    if value["ok"] == true && output.code == Some(0) {
        return serde_json::from_value(value["status"].clone()).map_err(|_| {
            ApiError::new(
                ErrorCode::CommunicationUnknown,
                "the worker status was unreadable; the outcome is unknown",
            )
        });
    }
    Err(ApiError::new(
        ErrorCode::Conflict,
        format!(
            "worker helper refused: {}",
            value["error"].as_str().unwrap_or("unspecified")
        ),
    ))
}

fn read_user_config(
    env: &BTreeMap<String, String>,
) -> Result<(std::path::PathBuf, String), ApiError> {
    let path = user_config_path(env).map_err(|e| invalid(e.to_string()))?;
    match std::fs::read_to_string(&path) {
        Ok(text) => Ok((path, text)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Ok((path, "schema_version = 1\n".to_string()))
        }
        Err(e) => Err(invalid(format!("user configuration unreadable: {e}"))),
    }
}

fn registered(env: &BTreeMap<String, String>, name: &str) -> Result<Option<Registered>, ApiError> {
    Ok(registrations(env)?
        .into_iter()
        .find(|worker| worker.id == name))
}

/// One `[[workers]]` entry of the user configuration.
pub struct Registered {
    pub system_user: bool,
    pub id: String,
    pub ssh: String,
    pub binary: Option<String>,
    /// Started on its own host with `worker --ephemeral`; it has no service.
    pub ephemeral: bool,
    /// The name it is shown and addressed by (`display_name`).
    pub display_name: Option<String>,
}

/// Every registered worker, in configuration order.
pub fn registrations(env: &BTreeMap<String, String>) -> Result<Vec<Registered>, ApiError> {
    let (path, text) = read_user_config(env)?;
    let user = crate::config::parse::parse_user(&path.to_string_lossy(), &text)
        .map_err(|e| invalid(e.to_string()))?;
    Ok(user
        .workers
        .into_iter()
        .map(|w| Registered {
            system_user: w.service_mode == Some(crate::config::model::ServiceMode::SystemUser),
            id: w.id,
            ssh: w.ssh,
            binary: w.binary,
            ephemeral: w.ephemeral.unwrap_or(false),
            display_name: w.display_name,
        })
        .collect())
}

/// Remove only the named `[[workers]]` tables, atomically, keeping every other
/// byte (comments and formatting included), like `register`.
pub(super) fn remove_registrations(
    env: &BTreeMap<String, String>,
    names: &[String],
) -> Result<(), ApiError> {
    let (path, text) = read_user_config(env)?;
    registrations(env)?;
    let kept = drop_worker_tables(&text, names)?;
    crate::config::parse::parse_user(&path.to_string_lossy(), &kept)
        .map_err(|e| invalid(e.to_string()))?;
    write_config(&path, &kept)
}

/// Split the text at table headers and drop each `[[workers]]` block whose
/// `id` is named. Worker subtables stay with their preceding array element.
fn drop_worker_tables(text: &str, names: &[String]) -> Result<String, ApiError> {
    let mut blocks: Vec<String> = vec![String::new()];
    for line in text.split_inclusive('\n') {
        let header = line.trim_start();
        if header.starts_with('[')
            && !header.starts_with("[workers.")
            && !header.starts_with("[[workers.")
        {
            blocks.push(String::new());
        }
        blocks.last_mut().expect("one block").push_str(line);
    }
    let mut out = String::new();
    for block in blocks {
        let header = block.lines().next().unwrap_or_default().trim();
        if header.split('#').next().unwrap_or_default().trim() == "[[workers]]" {
            let table: toml::Table = block.parse().map_err(|e| invalid(format!("{e}")))?;
            if table
                .get("workers")
                .and_then(toml::Value::as_array)
                .and_then(|workers| workers.first())
                .and_then(|worker| worker.get("id"))
                .and_then(toml::Value::as_str)
                .is_some_and(|id| names.iter().any(|n| n == id))
            {
                continue;
            }
        }
        out.push_str(&block);
    }
    let before: toml::Table = text.parse().map_err(|e| invalid(format!("{e}")))?;
    verify_kept_workers(&before, &out, names)?;
    Ok(out)
}

fn verify_kept_workers(
    before: &toml::Table,
    edited: &str,
    names: &[String],
) -> Result<(), ApiError> {
    let after: toml::Table = edited.parse().map_err(|e| invalid(format!("{e}")))?;
    let workers = |table: &toml::Table| {
        table
            .get("workers")
            .and_then(toml::Value::as_array)
            .cloned()
            .unwrap_or_default()
    };
    let expected: Vec<_> = workers(before)
        .into_iter()
        .filter(|w| {
            !w.get("id")
                .and_then(toml::Value::as_str)
                .is_some_and(|id| names.iter().any(|n| n == id))
        })
        .collect();
    if workers(&after) != expected {
        return Err(invalid(
            "workers list could not be edited in place; remove the entries by hand",
        ));
    }
    Ok(())
}

/// Append one `[[workers]]` table, atomically, keeping every other byte.
fn register(
    env: &BTreeMap<String, String>,
    name: &str,
    display_name: Option<&str>,
    ssh: &str,
    binary: Option<&str>,
    ephemeral: bool,
) -> Result<(), ApiError> {
    let (path, mut text) = read_user_config(env)?;
    if !text.ends_with('\n') {
        text.push('\n');
    }
    text.push_str(&format!(
        "\n[[workers]]\nid = {}\n",
        toml::Value::String(name.into())
    ));
    if let Some(shown) = display_name {
        text.push_str(&format!(
            "display_name = {}\n",
            toml::Value::String(shown.into())
        ));
    }
    text.push_str(&format!("ssh = {}\n", toml::Value::String(ssh.into())));
    if let Some(binary) = binary {
        text.push_str(&format!(
            "binary = {}\n",
            toml::Value::String(binary.into())
        ));
    }
    if ephemeral {
        text.push_str("ephemeral = true\n");
    }
    write_config(&path, &text)
}

/// Add `binary` to the existing `[[workers]]` table of `name`, keeping every
/// other byte. An entry that was written by hand in a shape this cannot find
/// is reported, never guessed at.
fn set_binary(env: &BTreeMap<String, String>, name: &str, binary: &str) -> Result<(), ApiError> {
    let (path, text) = read_user_config(env)?;
    let mut out = String::new();
    let mut done = false;
    let mut block = String::new();
    let mut in_workers = false;
    let flush = |out: &mut String, block: &mut String, in_workers: bool, done: &mut bool| {
        if in_workers && !*done {
            if let Ok(table) = block.parse::<toml::Table>() {
                let is_ours = table
                    .get("workers")
                    .and_then(|w| w.as_array())
                    .and_then(|a| a.first())
                    .and_then(|t| t.get("id"))
                    .and_then(|id| id.as_str())
                    == Some(name);
                if is_ours {
                    if !block.ends_with('\n') {
                        block.push('\n');
                    }
                    block.push_str(&format!(
                        "binary = {}\n",
                        toml::Value::String(binary.into())
                    ));
                    *done = true;
                }
            }
        }
        out.push_str(block);
        block.clear();
    };
    for line in text.split_inclusive('\n') {
        if line.trim_start().starts_with('[') {
            flush(&mut out, &mut block, in_workers, &mut done);
            in_workers = line.trim() == "[[workers]]";
        }
        block.push_str(line);
    }
    flush(&mut out, &mut block, in_workers, &mut done);
    if !done {
        return Err(invalid(format!(
            "could not record the binary path for worker {name}; add `binary = \"{binary}\"` to its [[workers]] table"
        )));
    }
    write_config(&path, &out)
}

/// Validate the whole result as a configuration, then replace the file atomically.
fn write_config(path: &Path, text: &str) -> Result<(), ApiError> {
    let user = crate::config::parse::parse_user(&path.to_string_lossy(), text)
        .map_err(|e| invalid(e.to_string()))?;
    let snapshot = crate::config::resolve::Loaded {
        path: path.to_string_lossy().into_owned(),
        value: user,
    };
    crate::config::resolve::resolve(&crate::config::resolve::Inputs {
        overlay: &crate::config::Overlay::default(),
        project: None,
        legacy: None,
        user: Some(&snapshot),
    })
    .map_err(|e| invalid(e.to_string()))?;
    let io = |e: std::io::Error| ApiError::new(ErrorCode::Internal, e.to_string());
    let parent = path
        .parent()
        .ok_or_else(|| invalid("configuration parent"))?;
    std::fs::create_dir_all(parent).map_err(io)?;
    let mut temporary = crate::platform::owned_temp::file_in(parent).map_err(io)?;
    temporary.write_all(text.as_bytes()).map_err(io)?;
    temporary.as_file().sync_all().map_err(io)?;
    temporary.persist(path).map_err(|e| io(e.error))?;
    std::fs::File::open(parent)
        .and_then(|d| d.sync_all())
        .map_err(io)?;
    Ok(())
}

/// What happened to the running resident when the registration changed.
#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ResidentReload {
    /// No resident is running; the next one reads the registration.
    NotRunning,
    /// A running resident now dials these workers; no restart is needed.
    Reloaded { connecting: Vec<String> },
    /// A resident is running but did not take the change.
    RestartRequired { reason: String },
}

#[derive(Debug, Serialize)]
pub struct AddResult {
    pub id: String,
    /// What the worker is shown as, when it has a display name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub ssh: String,
    /// The user configuration gained this entry now (false: it was already there).
    pub registered: bool,
    pub installed: bool,
    /// Registered as an ephemeral worker: nothing is installed on it.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub ephemeral: bool,
    /// The absolute binary path recorded for this worker.
    pub binary: Option<String>,
    pub status: Option<Status>,
    /// What the running resident did with the new registration.
    pub resident: ResidentReload,
}

fn target_of(ssh: &str) -> Result<SshTarget, ApiError> {
    SshTarget::parse(ssh).map_err(|e| invalid(e.to_string()))
}

fn check_name(name: &str) -> Result<(), ApiError> {
    WorkerId::parse(name).map_err(|e| invalid(format!("worker name: {e}")))?;
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    {
        return Err(invalid(
            "worker name: use letters, digits, '-', '_' and '.'",
        ));
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// What `workers add` was asked to do beyond registering the name.
#[derive(Clone, Copy, Debug, Default)]
pub struct AddOptions<'a> {
    /// Install the worker over SSH.
    pub install: bool,
    pub move_group: bool,
    /// Permit group join to replace an initialized singleton at the target.
    pub join_singleton: bool,
    /// Register an ephemeral worker (`ephemeral = true`).
    pub ephemeral: bool,
    /// The build to send instead of the parent's own binary (`--binary`).
    pub binary: Option<&'a Path>,
    /// `--download`: fetch the release build for a host of another platform.
    pub download: Option<Download<'a>>,
    /// `--id`: the id the worker already has; the name becomes its display
    /// name.
    pub id: Option<&'a str>,
}

/// Where `--download` fetches release builds from (`curl`, or a test's).
#[derive(Clone, Copy)]
pub struct Download<'a>(pub &'a dyn crate::service::self_update::Fetch);

impl std::fmt::Debug for Download<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Download")
    }
}

/// The build sent to a worker host.
pub(crate) struct Build {
    pub path: std::path::PathBuf,
    /// Made for the host: named with `--binary`, or fetched for its platform.
    pub explicit: bool,
    /// The private directory a fetched build is in, removed with this.
    _fetched: Option<crate::service::self_update::Unpacked>,
}

/// The private directories a fetched build is unpacked in, in the parent's
/// state directory; one an earlier, killed run left is swept first.
const FETCHED_PREFIX: &str = ".belt-worker-build-";

/// What a worker host is, for choosing a build: `uname -s` and `uname -m`.
const PLATFORM_COMMAND: &str = "uname -s; uname -m";

/// The build to send to `target`. A build named with `--binary` always wins:
/// a host without network access has no other way. Else, with `--download`
/// and a host of another platform than the parent's, the release build of
/// this version for the host's target, checked against the release's
/// `.sha256` and not run here. Else this binary.
fn choose_build(
    remote: &mut impl Remote,
    target: &SshTarget,
    exe: &Path,
    binary: Option<&Path>,
    download: Option<Download<'_>>,
    dir: &Path,
) -> Result<Build, ApiError> {
    let given = |path: &Path, explicit| Build {
        path: path.to_owned(),
        explicit,
        _fetched: None,
    };
    if let Some(binary) = binary {
        return Ok(given(binary, true));
    }
    let Some(Download(fetch)) = download else {
        return Ok(given(exe, false));
    };
    let unknown = |m: String| ApiError::new(ErrorCode::CommunicationUnknown, m);
    let probe = remote
        .run(target, PLATFORM_COMMAND, &[], Duration::from_secs(60))
        .map_err(unknown)?;
    if probe.code != Some(0) {
        return Err(unknown(format!(
            "the worker could not be probed over ssh (exit {}){}",
            probe.code.map_or("unknown".to_string(), |c| c.to_string()),
            target::shown_stderr(&probe.stderr)
        )));
    }
    let text = String::from_utf8_lossy(&probe.stdout).into_owned();
    let probe = target::parse_probe(&text);
    let parent = target::Platform::from_rust(remote.parent_os(), remote.parent_arch());
    // A platform no worker runs on is refused as it is without --download.
    let worker = target::decide(parent, probe.system, probe.machine, true).map_err(invalid)?;
    if !target::needs_download(parent, worker) {
        return Ok(given(exe, false));
    }
    use crate::service::self_update::{download_checked, plan};
    let version = env!("CARGO_PKG_VERSION");
    let fetched = plan::Version::parse(version)
        .ok_or_else(|| "this build has no release version".to_string())
        .and_then(|release| {
            crate::platform::owned_temp::sweep(dir, FETCHED_PREFIX);
            download_checked(
                fetch,
                &plan::files(release, worker.triple()),
                dir,
                FETCHED_PREFIX,
            )
            .map_err(|e| e.to_string())
        })
        .map_err(|why| invalid(target::download_failed(worker, version, &why)))?;
    // Said on stderr, so JSON output is unchanged: what goes is the release
    // of this version number, not a copy of this parent.
    eprintln!(
        "sending the release build of belt {version} for {} (checked against its .sha256), not this parent's own binary; a parent built from unreleased source names its own build with --binary",
        worker.triple()
    );
    Ok(Build {
        path: fetched.path.clone(),
        explicit: true,
        _fetched: Some(fetched),
    })
}

/// The local worker's name, refused as the name of a worker to add.
fn local_name_conflict() -> ApiError {
    ApiError::new(
        ErrorCode::Conflict,
        "member_identity_mismatch: the name belongs to the local worker; choose a distinct name with belt init --name on a new host",
    )
}

/// The worker `add_worker` registers.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Naming<'a> {
    /// A worker whose id is known: registered already, a peer in group
    /// join, or a `wrk_<ULID>` the user named. `display_name` is recorded
    /// only when the worker is not registered yet.
    Id {
        id: &'a WorkerId,
        display_name: Option<&'a str>,
    },
    /// A new worker shown as `display_name`. Its id is generated, and
    /// reserved before the first remote step, so that `workers add` run
    /// again after a failed install sends the same id.
    New { display_name: &'a str },
}

/// `workers add <name>`: `name` is a registered worker's id or display
/// name (added again), a generated id (`wrk_<ULID>`), or the display name of
/// a new worker, which gets a generated id.
#[allow(clippy::too_many_arguments)]
pub fn add(
    remote: &mut impl Remote,
    env: &BTreeMap<String, String>,
    spec: &Spec,
    exe: &Path,
    name: &str,
    ssh: Option<&str>,
    options: AddOptions<'_>,
    reload: impl FnOnce(&Spec) -> ResidentReload,
) -> Result<AddResult, ApiError> {
    check_name(name)?;
    if spec.worker_id.as_str() == name {
        return Err(local_name_conflict());
    }
    let parsed = |id: &str| WorkerId::parse(id).map_err(|e| invalid(format!("--id: {e}")));
    let names = names::load(env);
    let given = options.id.map(parsed).transpose()?;
    let (id, display_name) = match (names.add_target(name), given) {
        (AddTarget::Local, _) => return Err(local_name_conflict()),
        (AddTarget::Registered(id) | AddTarget::Id(id), Some(given)) if given.as_str() != id => {
            return Err(ApiError::new(
                ErrorCode::Conflict,
                format!("{name:?} names worker {id}, not {given}; nothing was changed"),
            ))
        }
        (AddTarget::Registered(id) | AddTarget::Id(id), _) => (parsed(&id)?, None),
        (AddTarget::New, Some(given)) => {
            if given == spec.worker_id || names.resolve(given.as_str()).is_some_and(|n| n.local) {
                return Err(local_name_conflict());
            }
            // An id that is registered already is added again by its name.
            if names.resolve(given.as_str()).is_some() {
                return Err(ApiError::new(
                    ErrorCode::Conflict,
                    format!(
                        "worker {given} is registered as {}; add it by that name",
                        names.label(given.as_str())
                    ),
                ));
            }
            (given, Some(name))
        }
        (AddTarget::New, None) => {
            return add_worker(
                remote,
                env,
                spec,
                exe,
                Naming::New { display_name: name },
                ssh,
                options,
                reload,
            )
        }
    };
    add_worker(
        remote,
        env,
        spec,
        exe,
        Naming::Id {
            id: &id,
            display_name,
        },
        ssh,
        options,
        reload,
    )
}

/// Enroll an existing member through its SSH helper; with `--install`, stage
/// a helper that can also install a new worker. Register only after enrollment
/// succeeds, then ask a running resident to reload the configuration.
#[allow(clippy::too_many_arguments)]
pub(crate) fn add_worker(
    remote: &mut impl Remote,
    env: &BTreeMap<String, String>,
    spec: &Spec,
    exe: &Path,
    naming: Naming<'_>,
    ssh: Option<&str>,
    options: AddOptions<'_>,
    reload: impl FnOnce(&Spec) -> ResidentReload,
) -> Result<AddResult, ApiError> {
    let install = options.install;
    if options.ephemeral && (install || options.binary.is_some() || options.move_group) {
        return Err(invalid(EPHEMERAL_NO_SERVICE));
    }
    if options.binary.is_some() && !install {
        return Err(invalid(
            "--binary names the build that --install sends; use it together with --install",
        ));
    }
    if options.download.is_some() && (!install || options.binary.is_some()) {
        return Err(invalid(
            "--download fetches the build that --install sends, unless --binary names one; use it with --install and without --binary",
        ));
    }
    let ssh = ssh.ok_or_else(|| invalid("--ssh is required"))?;
    let target = target_of(ssh)?;
    // Read (and so checked) before any remote step, whatever is added.
    let all = registrations(env)?;
    let existing = match naming {
        Naming::Id { id, .. } => all.into_iter().find(|w| w.id == id.as_str()),
        Naming::New { .. } => None,
    };
    if let Some(existing) = &existing {
        if existing.ssh != ssh {
            return Err(ApiError::new(
                ErrorCode::Conflict,
                "the worker is already registered with a different ssh destination",
            ));
        }
    }
    let ephemeral = match &existing {
        Some(existing) if existing.ephemeral && install => {
            return Err(invalid(EPHEMERAL_NO_SERVICE))
        }
        Some(existing) if !existing.ephemeral && options.ephemeral => {
            return Err(ApiError::new(
                ErrorCode::Conflict,
                "the worker is already registered as a persistent worker",
            ))
        }
        Some(existing) => existing.ephemeral,
        None => options.ephemeral,
    };
    // The id, and the display name a new registration records.
    let (id, display_name) = match naming {
        Naming::Id { id, display_name } => (id.clone(), display_name),
        // Nothing remote is changed for an ephemeral worker: a fresh id.
        Naming::New { display_name } if ephemeral => (WorkerId::generate(), Some(display_name)),
        // A reserved id that is registered or that the coordinator has
        // recorded (a worker added since, or retired) is never reused.
        Naming::New { display_name } => (
            names::reserved_id(&spec.state_dir, display_name, ssh, |id| {
                registered(env, id.as_str()).map_or(true, |r| r.is_some())
                    || names::coordinator_knows(env, id.as_str()) != Some(false)
            }),
            Some(display_name),
        ),
    };
    let name = id.as_str();
    // Before any remote step: a name that cannot be registered must not cost an install.
    if existing.is_none() {
        if spec.worker_id == id {
            return Err(local_name_conflict());
        }
        names::load(env)
            .claim(name, display_name)
            .map_err(|message| {
                ApiError::new(
                    ErrorCode::Conflict,
                    format!("{message} (belt workers rename <worker> <name> renames a worker)"),
                )
            })?;
    }
    let display_name = match &existing {
        Some(existing) => existing.display_name.clone(),
        None => display_name.filter(|shown| *shown != name).map(Into::into),
    };
    // Kept until the registration is written: run again after a failure,
    // `workers add` sends the id the host may already have.
    if let Naming::New { display_name } = naming {
        if !ephemeral {
            names::reserve(&spec.state_dir, display_name, ssh, &id)?;
        }
    }
    let (status, binary) = if !ephemeral {
        let build = if install {
            choose_build(
                remote,
                &target,
                exe,
                options.binary,
                options.download,
                &spec.state_dir,
            )?
        } else {
            Build {
                path: exe.to_owned(),
                explicit: false,
                _fetched: None,
            }
        };
        let status = install_remote(
            remote,
            spec,
            &build.path,
            build.explicit,
            options,
            existing.as_ref().and_then(|e| e.binary.as_deref()),
            name,
            &target,
            existing
                .as_ref()
                .is_some_and(|registration| registration.system_user),
        )
        .map_err(|e| match naming {
            // The host may have a worker of its own id already.
            Naming::New { .. } if e.code == ErrorCode::Conflict => ApiError::new(
                e.code,
                format!(
                    "{}; a host that already has a worker (set up by belt 0.7.1 or earlier, or added before) is added with --id <its worker id>",
                    e.message
                ),
            ),
            _ => e,
        })?;
        let binary = status.bridge_binary.clone();
        (Some(status), binary)
    } else {
        (None, existing.as_ref().and_then(|e| e.binary.clone()))
    };
    match &existing {
        None => register(
            env,
            name,
            display_name.as_deref(),
            ssh,
            binary.as_deref(),
            ephemeral,
        )?,
        Some(old) if old.binary != binary => {
            if let (Some(_), Some(new)) = (&old.binary, &binary) {
                return Err(ApiError::new(
                    ErrorCode::Conflict,
                    format!("the worker is registered with another binary path; expected {new}"),
                ));
            }
            if let Some(new) = &binary {
                set_binary(env, name, new)?;
            }
        }
        Some(_) => {}
    }
    // Registered: whatever reserved this id is done.
    names::release(&spec.state_dir, &id);
    let newly = existing.is_none();
    let resident = reload(spec);
    Ok(AddResult {
        id: name.into(),
        display_name,
        ssh: ssh.into(),
        registered: newly,
        installed: install,
        ephemeral,
        binary,
        status,
        resident,
    })
}

/// Make sure the binary `ship` (whose SHA-256 is `digest`) is staged on the
/// worker host and reports this parent's version. `explicit`: it was named
/// with `--binary`; without that the parent's own binary goes only to a
/// host of the parent's own OS and architecture. An already staged copy is
/// not sent again. A copy that does not report the parent's version is
/// removed again; nothing else on the host was touched by then.
fn ensure_staged(
    remote: &mut impl Remote,
    target: &SshTarget,
    ship: &Path,
    digest: &str,
    explicit: bool,
) -> Result<(), ApiError> {
    let internal = |e: &dyn std::fmt::Display| ApiError::new(ErrorCode::Internal, e.to_string());
    let unknown = |m: String| ApiError::new(ErrorCode::CommunicationUnknown, m);
    let probe = remote
        .run(target, &probe_command(digest), &[], Duration::from_secs(60))
        .map_err(unknown)?;
    if probe.code != Some(0) {
        return Err(ApiError::new(
            ErrorCode::CommunicationUnknown,
            format!(
                "the worker could not be probed over ssh (exit {}){}",
                probe.code.map_or("unknown".to_string(), |c| c.to_string()),
                target::shown_stderr(&probe.stderr)
            ),
        ));
    }
    let probe_text = String::from_utf8_lossy(&probe.stdout).into_owned();
    let probe = target::parse_probe(&probe_text);
    let parent = target::Platform::from_rust(remote.parent_os(), remote.parent_arch());
    target::decide(parent, probe.system, probe.machine, explicit).map_err(invalid)?;
    let expected = own_version();
    let reported = if probe.staged {
        // Before anything is installed or switched: the copy runs there and
        // is this parent's version.
        remote
            .run(
                target,
                &version_command(digest),
                &[],
                Duration::from_secs(60),
            )
            .map_err(unknown)?
    } else {
        // Staging and the version check share one connection; the marker
        // says which of the two a failure belongs to.
        // A binary that cannot be read here is this side's problem, not the
        // network's.
        std::fs::File::open(ship).map_err(|e| internal(&e))?;
        let compressed = probe.gzip && remote.can_compress();
        let out = remote
            .run_file(
                target,
                &stage_and_version_command(digest, compressed),
                ship,
                compressed,
                Duration::from_secs(600),
            )
            .map_err(unknown)?;
        let Some(answer) = target::after_marker(&out.stdout, STAGED_MARKER) else {
            return Err(ApiError::new(
                ErrorCode::CommunicationUnknown,
                format!(
                    "the binary could not be staged on the worker (exit {}){}",
                    out.code.map_or("unknown".to_string(), |c| c.to_string()),
                    target::shown_stderr(&out.stderr)
                ),
            ));
        };
        RemoteOutput {
            code: out.code,
            stdout: answer.to_vec(),
            stderr: out.stderr,
        }
    };
    if reported.code == Some(255) {
        return Err(ApiError::new(
            ErrorCode::CommunicationUnknown,
            format!(
                "the worker could not be asked for the version of the staged binary{}",
                target::shown_stderr(&reported.stderr)
            ),
        ));
    }
    if reported.code == Some(0) && target::version_matches(&expected, &reported.stdout) {
        return Ok(());
    }
    let removed = remote
        .run(
            target,
            &unstage_command(digest),
            &[],
            Duration::from_secs(60),
        )
        .is_ok_and(|out| out.code == Some(0));
    Err(invalid(format!(
        "the binary sent to the worker does not run there as this parent's version: it reported {} (exit {}), this parent is {}; a worker must run the parent's version, so nothing was installed or switched{}{}",
        target::shown_version(&reported.stdout),
        reported.code.map_or("unknown".to_string(), |code| code.to_string()),
        expected.trim(),
        if removed {
            " and the staged copy was removed"
        } else {
            "; the staged copy could not be removed"
        },
        target::shown_stderr(&reported.stderr)
    )))
}

#[allow(clippy::too_many_arguments)]
fn install_remote(
    remote: &mut impl Remote,
    spec: &Spec,
    ship: &Path,
    explicit_binary: bool,
    options: AddOptions<'_>,
    existing_binary: Option<&str>,
    name: &str,
    target: &SshTarget,
    system_user: bool,
) -> Result<Status, ApiError> {
    let internal = |e: &dyn std::fmt::Display| ApiError::new(ErrorCode::Internal, e.to_string());
    // What is sent: the build named with `--binary`, else this binary.
    let cluster = spec
        .expected_cluster
        .clone()
        .ok_or_else(|| invalid("the coordinator has no cluster identity; run init"))?;
    let cluster_expected = cluster.clone();
    let caller = crate::storage::CoordinatorStore::open_read_only(&spec.state_dir)
        .map_err(|e| internal(&e))?;
    if caller.cluster_id() != &cluster {
        return Err(invalid(
            "coordinator group differs from its retained configuration",
        ));
    }

    let key = crate::secrets::key::load(&spec.cluster_key_path).map_err(|e| internal(&e))?;
    let digest = worker_service::sha256_file(ship).map_err(|e| internal(&e))?;
    if options.install {
        ensure_staged(remote, target, ship, &digest, explicit_binary)?;
    }
    let request = InstallRequest {
        membership: Some(worker_service::Membership {
            caller_name: spec.worker_id.clone(),
            caller_id: caller.coordinator_id().clone(),
            move_group: options.move_group,
            join_singleton: options.join_singleton,
            install: options.install,
        }),
        system_user,
        schema: 1,
        cluster,
        worker_id: WorkerId::parse(name).map_err(|e| invalid(e.to_string()))?,
        key_file_text: format!("{}\n", hex(key.as_bytes())),
        binary_sha256: digest.clone(),
    };
    let body = serde_json::to_vec(&request).map_err(|e| internal(&e))?;
    let command = if options.install {
        install_command(&digest)
    } else {
        launch(existing_binary, &digest, "'worker-service' 'install'")
    };
    let out = remote
        .run(target, &command, &body, Duration::from_secs(300))
        .map_err(|m| ApiError::new(ErrorCode::CommunicationUnknown, m))?;
    let status = parse_reply(&out)?;
    // The host already had belt: the staged copy was only for a first install.
    if options.install && status.membership_only {
        let _ = remote.run(
            target,
            &unstage_command(&digest),
            &[],
            Duration::from_secs(60),
        );
    }
    if status.system_user != system_user {
        return Err(ApiError::new(
            ErrorCode::Conflict,
            "installed service mode differs from the worker registration",
        ));
    }
    if !status.membership_only && (!status.ready || status.loaded != Some(true)) {
        return Err(ApiError::new(
            ErrorCode::CommunicationUnknown,
            "the service was installed but the worker agent did not become ready; run workers add --install again to continue",
        ));
    }
    let binary = status.bridge_binary.clone().ok_or_else(|| {
        ApiError::new(
            ErrorCode::CommunicationUnknown,
            "the worker did not report its installed binary path; nothing was registered",
        )
    })?;
    if status.worker_id.as_str() != name || status.cluster != cluster_expected {
        return Err(ApiError::new(
            ErrorCode::Conflict,
            "the helper answered for a different worker or cluster; nothing was registered",
        ));
    }
    // An initialized member's shared bridge belongs to the resident task;
    // enrollment uses the authenticated SSH helper's current identity.
    if status.coordinator_id.is_none() && status.ready {
        // The capability check: the path and the transport the resident will use.
        let (answered_cluster, answered_worker) = remote
            .bridge_hello(target, &binary, &status.cluster)
            .map_err(|m| {
                ApiError::new(
                    ErrorCode::CommunicationUnknown,
                    format!(
                    "the worker bridge could not be started over ssh: {m}; nothing was registered"
                ),
                )
            })?;
        if answered_worker.as_str() != name
            || answered_cluster != status.cluster
            || status.cluster != cluster_expected
        {
            return Err(ApiError::new(
            ErrorCode::Conflict,
            "the worker bridge answered for a different worker or cluster; nothing was registered",
        ));
        }
    }
    if let Some(coordinator) = &status.coordinator_id {
        std::fs::create_dir_all(&spec.worker_state_dir).map_err(|e| internal(&e))?;
        crate::storage::WorkerStore::open(&spec.worker_state_dir, &spec.worker_id)
            .and_then(|store| {
                store
                    .for_member(coordinator)
                    .replace_member_pin(name, crate::platform::wall_ms())
            })
            .map_err(|e| internal(&e))?;
    }
    Ok(status)
}

/// Whether `status` shows what `action` asked for. Anything else is an
/// error: a command never reports a state the host did not show.
fn check_outcome(action: Lifecycle, status: &Status) -> Result<(), ApiError> {
    let unmet = |what: &str| {
        Err(ApiError::new(
            ErrorCode::Conflict,
            format!("the worker did not reach the requested state: {what}"),
        ))
    };
    match action {
        Lifecycle::Start if status.loaded != Some(true) => unmet("the service is not loaded"),
        Lifecycle::Stop { .. } if status.loaded != Some(false) => {
            unmet("the service is not confirmed stopped")
        }
        Lifecycle::Drain if !status.draining => unmet("the worker is not draining"),
        Lifecycle::Resume if status.draining => unmet("the worker is still draining"),
        Lifecycle::RefreshEnv if status.loaded != Some(true) => {
            unmet("the service is not loaded again")
        }
        _ => Ok(()),
    }
}

/// The sentence for a successful `action`. A started service whose agent does
/// not accept connections yet is said to be exactly that.
pub fn describe(name: &str, action: Lifecycle, status: &Status) -> String {
    match action {
        Lifecycle::Start if !status.ready => {
            format!("worker {name} started; its agent is not accepting connections yet")
        }
        Lifecycle::Start => format!("worker {name} started"),
        Lifecycle::Stop { .. } => format!("worker {name} stopped"),
        Lifecycle::Drain => format!("worker {name} draining"),
        Lifecycle::Resume => format!("worker {name} resumed"),
        Lifecycle::RefreshEnv => {
            format!("worker {name} restarted with the PATH of its login shell")
        }
    }
}

/// `workers start|stop|drain|resume` for a registered worker.
pub fn lifecycle(
    remote: &mut impl Remote,
    env: &BTreeMap<String, String>,
    spec: &Spec,
    exe: &Path,
    name: &str,
    action: Lifecycle,
) -> Result<Status, ApiError> {
    check_name(name)?;
    let registration = registered(env, name)?
        .ok_or_else(|| ApiError::new(ErrorCode::NotFound, "no such worker is registered"))?;
    if registration.ephemeral {
        return Err(invalid(EPHEMERAL_NO_SERVICE));
    }
    let cluster = spec
        .expected_cluster
        .as_ref()
        .ok_or_else(|| invalid("the coordinator has no cluster identity; run init"))?;
    let target = target_of(&registration.ssh)?;
    let digest = worker_service::sha256_file(exe)
        .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?;
    if matches!(
        action,
        Lifecycle::Stop {
            all_submitters: false,
            ..
        }
    ) {
        let active = remote
            .own_runs_active(
                &target,
                registration.binary.as_deref().unwrap_or("belt"),
                spec,
                name,
            )
            .map_err(|message| ApiError::new(ErrorCode::CommunicationUnknown,
                format!("target {name} cannot be reached for inspect: {message}; --all-submitters stops it without the check")))?;
        match active {
            Some(false) => {},
            Some(true) => return Err(ApiError::new(ErrorCode::Conflict,
                format!("target {name} has its own non-terminal runs; use --all-submitters to stop"))),
            None => return Err(ApiError::new(ErrorCode::Conflict,
                format!("target {name} cannot tell whether it has its own non-terminal runs; use --all-submitters to stop"))),
        }
    }
    let wait = STOP_WAIT_SECS;
    // Which member asks decides whose live work blocks a stop. Unreadable:
    // none is named and every member's work blocks it.
    let caller = crate::storage::CoordinatorStore::open_read_only(&spec.state_dir)
        .ok()
        .map(|store| store.coordinator_id().clone());
    let timeout = match action {
        Lifecycle::Stop { .. } | Lifecycle::RefreshEnv => Duration::from_secs(wait + 120),
        _ => Duration::from_secs(120),
    };
    let out = remote
        .run(
            &target,
            &helper_command(
                registration.binary.as_deref(),
                &digest,
                action,
                wait,
                caller.as_ref(),
            ),
            &[],
            timeout,
        )
        .map_err(|m| ApiError::new(ErrorCode::CommunicationUnknown, m))?;
    let status = parse_reply(&out)?;
    // Do not accept an answer about some other worker or another cluster.
    if status.worker_id.as_str() != name || &status.cluster != cluster {
        return Err(ApiError::new(
            ErrorCode::Conflict,
            "the host answered for a different worker identity or cluster",
        ));
    }
    check_outcome(action, &status)?;
    Ok(status)
}

/// Ask a running resident to dial workers added since it started. No
/// resident is not an error; any other failure is said, not hidden.
pub fn reload_resident(spec: &Spec) -> ResidentReload {
    let Some(cluster) = spec.expected_cluster.clone() else {
        return ResidentReload::NotRunning;
    };
    let Ok(client) = super::resident::Client::load(&spec.state_dir, cluster) else {
        return ResidentReload::NotRunning;
    };
    let restart = |reason: String| ResidentReload::RestartRequired {
        reason: format!("{reason}; the worker stays unconnected until the resident restarts"),
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => return restart(e.to_string()),
    };
    match runtime.block_on(client.request(super::resident::Operation::ReloadWorkers)) {
        Ok(super::resident::Reply::WorkersReloaded { connecting }) => {
            ResidentReload::Reloaded { connecting }
        }
        Ok(super::resident::Reply::ControlError { error }) => restart(error.message),
        Ok(_) => restart("the resident did not understand the request".into()),
        Err(e) => restart(format!("the resident did not answer: {e}")),
    }
}

/// What `workers forget` did.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct ForgetResult {
    pub id: String,
    /// An identity was recorded for the worker and is retired now: a worker
    /// that comes back with it is refused.
    pub identity_retired: bool,
    /// The attempts that were ended as `interrupted` (`cancelled` when
    /// their cancel had been asked for), oldest first.
    pub ended: Vec<crate::ids::AttemptId>,
}

/// `workers forget <name>`: declare an ephemeral worker gone. The running
/// resident decides and does it (`ask`); this side only reads its answer and
/// never reports a forget the resident did not confirm.
pub fn forget(
    name: &str,
    ask: impl FnOnce(WorkerId) -> Result<super::resident::Reply, String>,
) -> Result<ForgetResult, ApiError> {
    use super::resident::Reply;
    check_name(name)?;
    let worker = WorkerId::parse(name).map_err(|e| invalid(e.to_string()))?;
    match ask(worker) {
        Ok(Reply::WorkerForgotten {
            identity_retired,
            ended,
        }) => Ok(ForgetResult {
            id: name.into(),
            identity_retired,
            ended,
        }),
        Ok(Reply::ControlError { error }) => Err(error),
        Ok(Reply::Stopping) => Err(ApiError::new(
            ErrorCode::CommunicationUnknown,
            "the coordinator resident is stopping; nothing was forgotten, run workers forget again when it runs",
        )),
        Ok(_) => Err(ApiError::new(
            ErrorCode::Conflict,
            "the coordinator resident did not understand the request; restart it so that it runs this binary, then run workers forget again (nothing was changed)",
        )),
        Err(why) => Err(ApiError::new(
            ErrorCode::CommunicationUnknown,
            format!("the coordinator resident did not answer ({why}); the resident carries out a forget, so whether anything changed is not known: run workers forget again while it runs"),
        )),
    }
}

/// Ask the running resident. Nothing is started for it.
pub fn ask_resident_to_forget(
    spec: &Spec,
    worker: WorkerId,
) -> Result<super::resident::Reply, String> {
    resident_request(spec, super::resident::Operation::ForgetWorker { worker })
}

fn resident_request(
    spec: &Spec,
    operation: super::resident::Operation,
) -> Result<super::resident::Reply, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    resident_request_on(&runtime, spec, operation)
}

/// [`resident_request`] on a runtime the caller keeps (`top` asks at every
/// refresh).
fn resident_request_on(
    runtime: &tokio::runtime::Runtime,
    spec: &Spec,
    operation: super::resident::Operation,
) -> Result<super::resident::Reply, String> {
    let cluster = spec
        .expected_cluster
        .clone()
        .ok_or("the coordinator has no cluster identity; run init")?;
    let client = super::resident::Client::load(&spec.state_dir, cluster)
        .map_err(|_| "it is not running".to_string())?;
    runtime
        .block_on(client.request(operation))
        .map_err(|e| e.to_string())
}

pub fn describe_forget(result: &ForgetResult) -> String {
    let identity = if result.identity_retired {
        "its identity is retired and is refused if it comes back"
    } else {
        "no identity was recorded for it"
    };
    match result.ended.len() {
        0 => format!(
            "forgot worker {}: {identity}; it held no attempt",
            result.id
        ),
        1 => format!("forgot worker {}: {identity}; 1 attempt ended", result.id),
        n => format!(
            "forgot worker {}: {identity}; {n} attempts ended",
            result.id
        ),
    }
}

/// A worker-supplied text without control characters (escape sequences,
/// newlines), so it cannot rewrite the parent's terminal.
pub(super) fn strip_control(text: &str) -> String {
    text.chars().filter(|c| !c.is_control()).collect()
}

/// [`strip_control`], cut to a length a terminal line can hold.
fn plain(text: &str) -> String {
    strip_control(text).chars().take(200).collect()
}

/// What a worker answered to `worker-service env`. A binary that does not
/// know the action, a newer or damaged report and a login banner each get
/// their own message: none is turned into an empty difference.
fn parse_env_reply(out: &RemoteOutput, name: &str) -> Result<EnvReport, ApiError> {
    let conflict = |message: String| ApiError::new(ErrorCode::Conflict, message);
    let upgrade = format!("run workers upgrade {name}");
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&out.stdout) else {
        let text = String::from_utf8_lossy(&out.stdout);
        let banner = text
            .lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .any(|v| v.get("ok").is_some());
        return Err(conflict(if banner {
            "the worker printed other output (a login banner?) before its environment report; \
             silence it for non-interactive ssh sessions"
                .to_string()
        } else if text.trim().is_empty() {
            format!("the worker's binary gave no environment report; it may be too old: {upgrade}")
        } else {
            format!(
                "the worker's answer is not an environment report; its binary may be too old: {upgrade}"
            )
        }));
    };
    if value["ok"] == true {
        let version = value["env"]["schema_version"].as_u64();
        return match version {
            Some(v) if v > u64::from(envdiff::SCHEMA) => Err(conflict(format!(
                "the worker reports environment schema {v}, newer than this machine understands ({}); upgrade belt here",
                envdiff::SCHEMA
            ))),
            Some(v) if v < u64::from(envdiff::SCHEMA) => Err(conflict(format!(
                "the worker reports environment schema {v}, older than this machine's {}: {upgrade}",
                envdiff::SCHEMA
            ))),
            _ => serde_json::from_value(value["env"].clone()).map_err(|e| {
                conflict(format!(
                    "the worker's environment report is damaged ({}); if it persists: {upgrade}",
                    plain(&e.to_string())
                ))
            }),
        };
    }
    Err(conflict(format!(
        "worker environment report refused: {}",
        value["error"]
            .as_str()
            .map_or_else(|| "unspecified".to_string(), plain)
    )))
}

/// The environment of a registered worker, measured by its own binary.
pub fn fetch_env(
    remote: &mut (impl Remote + ?Sized),
    env: &BTreeMap<String, String>,
    exe: &Path,
    name: &str,
) -> Result<EnvReport, ApiError> {
    check_name(name)?;
    let registration = registered(env, name)?
        .ok_or_else(|| ApiError::new(ErrorCode::NotFound, "no such worker is registered"))?;
    if registration.ephemeral {
        let spec = super::context::runtime_spec(env)?;
        let worker = WorkerId::parse(name)
            .map_err(|e| ApiError::new(ErrorCode::InvalidInput, e.to_string()))?;
        return match resident_request(&spec, super::resident::Operation::EnvReport { worker }) {
            Ok(super::resident::Reply::EnvReport { environment }) => Ok(environment),
            Ok(super::resident::Reply::ControlError { error }) => Err(error),
            Ok(_) => Err(ApiError::new(
                ErrorCode::ProtocolIncompatible,
                "resident did not return the worker environment",
            )),
            Err(message) => Err(ApiError::new(ErrorCode::CommunicationUnknown, message)),
        };
    }
    let target = target_of(&registration.ssh)?;
    let digest = worker_service::sha256_file(exe)
        .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?;
    let out = remote
        .run(
            &target,
            &env_command(registration.binary.as_deref(), &digest),
            &[],
            Duration::from_secs(60),
        )
        .map_err(|m| ApiError::new(ErrorCode::CommunicationUnknown, m))?;
    parse_env_reply(&out, name)
}

#[derive(Debug, Serialize)]
pub struct WorkerDiff {
    pub worker: String,
    pub all_same: bool,
    pub items: Vec<Item>,
    /// Why this worker could not be measured; `items` is empty then.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// `workers diff [<worker>]`: the parent's environment against each named
/// (or every registered) worker. `local` measures the parent. Without a name
/// one worker that cannot be measured does not stop the others: it gets its
/// own entry with the reason. A named worker that fails is an error.
pub fn diff_workers(
    remote: &mut impl Remote,
    env: &BTreeMap<String, String>,
    exe: &Path,
    name: Option<&str>,
    local: impl FnOnce() -> Result<EnvReport, String>,
) -> Result<Vec<WorkerDiff>, ApiError> {
    let names = match name {
        Some(name) => vec![name.to_string()],
        None => registered_names(env)?,
    };
    if names.is_empty() {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            "no workers are registered; add one with workers add",
        ));
    }
    let parent = local().map_err(|e| ApiError::new(ErrorCode::Internal, e))?;
    // Every worker is asked at the same time (a named one is one ask), and the
    // answers come back in the order of the names.
    let fetched = fan_out(remote, names.clone(), &|handle, worker: String| {
        fetch_env(handle, env, exe, &worker)
    });
    let mut out = Vec::new();
    for (worker, fetched) in names.into_iter().zip(fetched) {
        match fetched {
            Ok(report) => {
                let items = envdiff::diff(&parent, &report);
                out.push(WorkerDiff {
                    all_same: envdiff::all_same(&items),
                    worker,
                    items,
                    error: None,
                });
            }
            Err(e) if name.is_some() => return Err(e),
            Err(e) => out.push(WorkerDiff {
                worker,
                all_same: false,
                items: Vec::new(),
                error: Some(plain(&e.message)),
            }),
        }
    }
    Ok(out)
}

/// Why a version was not installed.
#[derive(Debug)]
pub enum InstallError {
    /// This version could not be installed; the other steps go on, and the
    /// version is reported as blocked.
    Failed(String),
    /// Nothing can be installed on this worker now (no resident, a worker
    /// that must be upgraded first, no answer): the sync ends here.
    Stop(ApiError),
}

/// Installs one version on a worker through its version manager, by the same
/// admitted setup path a placed attempt uses. The production one
/// ([`warmup::ResidentWarmup`]) asks the running resident, which asks the
/// worker over the link it already holds.
pub trait Installer {
    fn install(&mut self, worker: &str, step: &InstallStep) -> Result<Installed, InstallError>;
}

/// What an install that did not fail did on the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Installed {
    /// It installed the version.
    Now,
    /// The worker had the version already and did nothing.
    Already,
}

#[derive(Debug, Serialize)]
pub struct SyncResult {
    pub worker: String,
    pub installed: Vec<InstallStep>,
    /// The worker now matches the parent in everything `workers diff` shows.
    /// False only with `--project`: the project's requirements are met while
    /// a tool the project declares still differs from the parent.
    pub in_sync: bool,
    /// Differences from the parent sync cannot close (Xcode, a helper, the
    /// platform), each with what a person does about it. They do not fail
    /// the sync.
    pub notices: Vec<Blocked>,
}

/// Directories whose workflow files `--project` reads (the project's own
/// workflow locations; a link at any step is not followed).
const WORKFLOW_DIRS: &[&str] = &[".ci/workflows", ".github/workflows"];

/// One small regular file below `root`: `None` when it is not there. A link,
/// a special file or a file over the size limit is refused, and nothing
/// below follows a link the project holds.
fn read_small(root: &Path, name: &str) -> Result<Option<Vec<u8>>, ApiError> {
    let bad = |what: &str| invalid(format!("project version files: {what}"));
    let file = match crate::platform::open_beneath(root, Path::new(name)) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(bad(&format!("{name} is not a small regular file"))),
    };
    let meta = file
        .metadata()
        .map_err(|_| bad(&format!("{name} is unreadable")))?;
    if !meta.is_file() || meta.len() > crate::toolchain::declarations::MAX_DOCUMENT_BYTES as u64 {
        return Err(bad(&format!("{name} is not a small regular file")));
    }
    let mut bytes = Vec::new();
    file.take(crate::toolchain::declarations::MAX_DOCUMENT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| bad(&format!("{name} is unreadable")))?;
    Ok(Some(bytes))
}

/// The workflow files of the project (`.yml` and `.yaml` directly in a
/// workflow directory that is itself a plain directory), by relative path.
fn workflow_files(root: &Path) -> Result<Vec<String>, ApiError> {
    let bad = |what: String| invalid(format!("project workflows: {what}"));
    let mut found = Vec::new();
    for dir in WORKFLOW_DIRS {
        // Every component is looked at without following a link.
        let mut at = root.to_path_buf();
        let mut plain = true;
        for part in dir.split('/') {
            at.push(part);
            plain = std::fs::symlink_metadata(&at).is_ok_and(|m| m.is_dir());
            if !plain {
                break;
            }
        }
        if !plain {
            continue;
        }
        let entries = std::fs::read_dir(&at).map_err(|_| bad(format!("{dir} is unreadable")))?;
        for entry in entries {
            let entry = entry.map_err(|_| bad(format!("{dir} is unreadable")))?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.ends_with(".yml") || name.ends_with(".yaml") {
                found.push(format!("{dir}/{name}"));
            }
        }
    }
    found.sort();
    if found.len() > crate::toolchain::declarations::MAX_DOCUMENTS {
        return Err(bad("too many workflow files".into()));
    }
    Ok(found)
}

/// Whether `dir` holds a version file or a workflow directory: what
/// `workers sync` takes for the project when none is named.
pub fn is_project(dir: &Path) -> bool {
    crate::toolchain::declarations::VERSION_FILES
        .iter()
        .chain(WORKFLOW_DIRS)
        .any(|name| std::fs::symlink_metadata(dir.join(name)).is_ok())
}

/// The project's version requirements per tool, read from the version files
/// directly under `dir` and from the `setup-*` inputs of its workflows (never
/// followed through a link, bounded in size). A workflow step that pins a
/// different version of a tool than another step is a requirement of its own:
/// the worker needs every version the project runs.
pub fn read_project_requirements(
    dir: &Path,
) -> Result<Vec<crate::toolchain::versions::EffectiveRequirement>, ApiError> {
    read_project_setup(dir).map(|(requirements, _)| requirements)
}

/// [`read_project_requirements`] with what was left out: one line for each
/// version file of a setup step that is in a format of its own (`go.mod`,
/// `pyproject.toml`) and so is not read as a version.
pub fn read_project_setup(
    dir: &Path,
) -> Result<
    (
        Vec<crate::toolchain::versions::EffectiveRequirement>,
        Vec<String>,
    ),
    ApiError,
> {
    use crate::toolchain::{declarations, versions};
    let bad = |what: &str| invalid(format!("project version files: {what}"));
    // Resolved once, so that nothing below follows a link the project holds.
    let root = std::fs::canonicalize(dir).map_err(|_| bad("the project is not a directory"))?;
    if !root.is_dir() {
        return Err(bad("the project is not a directory"));
    }
    let mut documents = BTreeMap::new();
    for name in declarations::VERSION_FILES {
        // Every directory of the name (`.fvm`) and the file are opened one by
        // one without following a link.
        let Some(bytes) = read_small(&root, name)? else {
            continue;
        };
        let doc = declarations::Document::new(name, &bytes)
            .map_err(|d| bad(&format!("{name}: {}", d.code)))?;
        documents.insert(name.to_string(), doc);
    }
    let workflows = workflow_files(&root)?;
    let mut extra = Vec::new();
    for name in &workflows {
        let bytes = read_small(&root, name)?.ok_or_else(|| bad(&format!("{name} is gone")))?;
        let doc = declarations::Document::new(name, &bytes)
            .map_err(|d| bad(&format!("{name}: {}", d.code)))?;
        // A version file a recognized setup action names is read too; the
        // path is relative to the project, as in a captured source.
        extra.extend(
            declarations::workflow_version_files(&doc)
                .map_err(|d| bad(&format!("{name}: {}", d.code)))?,
        );
        documents.insert(name.clone(), doc);
    }
    for name in extra {
        if documents.contains_key(&name) {
            continue;
        }
        if let Some(bytes) = read_small(&root, &name)? {
            let doc = declarations::Document::new(&name, &bytes)
                .map_err(|d| bad(&format!("{name}: {}", d.code)))?;
            documents.insert(name, doc);
        }
    }
    if documents.is_empty() {
        return Err(bad(&format!(
            "no version files or workflows found in {}",
            dir.display()
        )));
    }
    let read = declarations::read_setup("", &documents, &workflows).map_err(|d| {
        bad(&format!(
            "{}{}",
            d.code,
            d.locations
                .first()
                .map(|l| format!(" at {}:{}", l.path, l.first_line))
                .unwrap_or_default()
        ))
    })?;
    let mut skipped: Vec<String> = Vec::new();
    for s in &read.skipped {
        let tool = s.tool.as_str();
        skipped.push(format!(
            "{}:{}: {tool}: the version file {} is not a plain version file; no {tool} version is taken from this step",
            s.step.path, s.step.first_line, s.value
        ));
    }
    let found = read.declarations;
    let scopes = versions::requirement_scopes(&found);
    let mut out: Vec<versions::EffectiveRequirement> = Vec::new();
    for scope in scopes {
        for requirement in versions::effective(&found, &scope).map_err(|d| bad(&d.code))? {
            if !out
                .iter()
                .any(|r| r.tool == requirement.tool && r.constraints == requirement.constraints)
            {
                out.push(requirement);
            }
        }
    }
    Ok((out, skipped))
}

fn blocked_error(name: &str, installed: &[InstallStep], blocked: &[Blocked]) -> ApiError {
    ApiError::blocked(
        crate::error::BlockedReason::EnvironmentMismatch,
        envsync::render_blocked(name, installed, blocked),
    )
}

/// `workers sync <worker> [--project <dir>]`. Installs what the worker's
/// version manager may, then reports every difference that still needs a
/// person. A failed install is never success, and no other version stands in.
pub fn sync_worker(
    remote: &mut impl Remote,
    env: &BTreeMap<String, String>,
    exe: &Path,
    name: &str,
    local: impl FnOnce() -> Result<EnvReport, String>,
    project: Option<&[crate::toolchain::versions::EffectiveRequirement]>,
    installer: &mut dyn Installer,
) -> Result<SyncResult, ApiError> {
    let parent = local().map_err(|e| ApiError::new(ErrorCode::Internal, e))?;
    sync_measured(
        name,
        &parent,
        || fetch_env(remote, env, exe, name),
        project,
        installer,
    )
}

/// `error`, with what was installed before it said first.
fn after_installing(installed: &[InstallStep], what: &str, error: ApiError) -> ApiError {
    if installed.is_empty() {
        return error;
    }
    let list: Vec<String> = installed
        .iter()
        .map(|s| format!("{} {}", s.tool, s.version))
        .collect();
    ApiError {
        message: format!(
            "installed {}, but {what}: {}",
            list.join(", "),
            error.message
        ),
        ..error
    }
}

/// [`sync_worker`] with the worker's measurement given: `measure` is asked
/// once before the installs and once after them.
pub fn sync_measured(
    name: &str,
    parent: &EnvReport,
    mut measure: impl FnMut() -> Result<EnvReport, ApiError>,
    project: Option<&[crate::toolchain::versions::EffectiveRequirement]>,
    installer: &mut dyn Installer,
) -> Result<SyncResult, ApiError> {
    let worker = measure()?;
    let first = envsync::plan(parent, &worker, project);
    // What this sync installed, and every step the worker now says it has
    // (a version it had already is there, but was not installed here).
    let mut installed = Vec::new();
    let mut settled = Vec::new();
    let mut blocked = Vec::new();
    for step in &first.install {
        match installer.install(name, step) {
            Ok(how) => {
                if how == Installed::Now {
                    installed.push(step.clone());
                }
                settled.push(step.clone());
            }
            Err(InstallError::Failed(reason)) => blocked.push(Blocked {
                subject: step.tool.clone(),
                missing: format!("{} {} was not installed", step.tool, step.version),
                steps: reason,
            }),
            Err(InstallError::Stop(error)) => {
                return Err(after_installing(
                    &installed,
                    &format!("{} {} was not installed", step.tool, step.version),
                    error,
                ))
            }
        }
    }
    let mut notices = first.notices.clone();
    let last = if settled.is_empty() {
        blocked.extend(first.blocked);
        worker
    } else {
        // Look again: what the worker says it has must now be there, whether
        // it was installed here or not. If the worker cannot be measured,
        // what was installed so far is still said.
        let after = measure().map_err(|e| {
            after_installing(&installed, "the worker could not be measured afterwards", e)
        })?;
        let again = envsync::plan(parent, &after, project);
        notices = again.notices.clone();
        blocked.extend(envsync::verify(&settled, again));
        after
    };
    if blocked.is_empty() {
        Ok(SyncResult {
            worker: name.into(),
            installed,
            in_sync: envdiff::all_same(&envdiff::diff(parent, &last)),
            notices,
        })
    } else {
        Err(blocked_error(name, &installed, &blocked))
    }
}

/// One line for a sync that ended without anything blocked. It says "in
/// sync" exactly when `in_sync` is true; otherwise it leads with what is
/// still different, and says the project's requirements are met only when a
/// project was given.
pub fn render_sync(done: &SyncResult, project: bool) -> String {
    let name = &done.worker;
    let state = match (done.in_sync, project) {
        (true, _) => format!("worker {name} is in sync"),
        (false, true) => format!(
            "worker {name} is not in sync with the parent: it meets the project's requirements, and still differs from the parent where the project declares a tool (see workers diff {name})"
        ),
        (false, false) => format!(
            "worker {name} is not in sync with the parent: nothing is left for sync to install (see workers diff {name})"
        ),
    };
    if done.installed.is_empty() {
        return state;
    }
    let list: Vec<String> = done
        .installed
        .iter()
        .map(|s| format!("{} {}", s.tool, s.version))
        .collect();
    format!("{state}; installed {}", list.join(", "))
}

/// [`render_sync`], then one line for each difference left to a person.
pub fn render_sync_with_notices(done: &SyncResult, project: bool) -> String {
    let mut lines = vec![render_sync(done, project)];
    lines.extend(
        done.notices
            .iter()
            .map(|n| format!("notice: {}: {}", n.missing, n.steps)),
    );
    lines.join("\n")
}

fn registered_names(env: &BTreeMap<String, String>) -> Result<Vec<String>, ApiError> {
    let (path, text) = read_user_config(env)?;
    let user = crate::config::parse::parse_user(&path.to_string_lossy(), &text)
        .map_err(|e| invalid(e.to_string()))?;
    Ok(user.workers.into_iter().map(|w| w.id).collect())
}

/// Plain text for `workers diff`: one line per item.
pub fn render_diff(diffs: &[WorkerDiff]) -> String {
    let mut lines = Vec::new();
    for d in diffs {
        lines.push(format!("worker {}", d.worker));
        if let Some(error) = &d.error {
            lines.push(format!("  could not be measured: {error}"));
        }
        for i in &d.items {
            let class = serde_json::to_value(i.class)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default();
            let mut line = format!(
                "  {:<24} {:<16} parent={} worker={}",
                i.subject,
                class,
                i.parent.as_deref().unwrap_or("-"),
                i.worker.as_deref().unwrap_or("-")
            );
            if let Some(steps) = &i.steps {
                line.push_str(&format!("  -> {steps}"));
            }
            // Values come from the worker's report.
            lines.push(strip_control(&line));
        }
    }
    lines.join("\n")
}

/// Ask a running resident which build it is. Missing credentials or a socket
/// nobody listens on mean no resident runs; a resident that is there and
/// does not answer the question is said to be unknown, never absent.
pub fn resident_build(spec: &Spec) -> ResidentBuild {
    let Some(cluster) = spec.expected_cluster.clone() else {
        return ResidentBuild::NotRunning;
    };
    let Ok(client) = super::resident::Client::load(&spec.state_dir, cluster) else {
        return ResidentBuild::NotRunning;
    };
    let unknown = |reason: String| ResidentBuild::Unknown { reason };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => return unknown(e.to_string()),
    };
    resident_answer(runtime.block_on(client.request(super::resident::Operation::Build)))
}

fn resident_answer(answer: anyhow::Result<super::resident::Reply>) -> ResidentBuild {
    use std::io::ErrorKind::{ConnectionRefused, NotFound};
    match answer {
        Ok(super::resident::Reply::Build {
            binary_sha256,
            features,
            required_features,
        }) => ResidentBuild::Running {
            binary_sha256,
            features,
            required_features,
        },
        Ok(super::resident::Reply::Error { message }) => ResidentBuild::Unknown { reason: message },
        Ok(_) => ResidentBuild::Unknown {
            reason: "it did not understand the question".into(),
        },
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| matches!(e.kind(), ConnectionRefused | NotFound)) =>
        {
            ResidentBuild::NotRunning
        }
        Err(error) => ResidentBuild::Unknown {
            reason: format!("it did not answer: {error}"),
        },
    }
}

pub(super) fn emit(
    json: bool,
    result: Result<serde_json::Value, ApiError>,
    text: impl FnOnce() -> String,
) -> i32 {
    match result {
        Ok(value) => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":true,"result":value})
                );
            } else {
                println!("{}", text());
            }
            crate::cli::exit::SUCCESS
        }
        Err(error) => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":false,"error":error})
                );
            } else {
                eprintln!("error: {}", error.message);
            }
            error.code.exit_code()
        }
    }
}

type WorkerConnections = BTreeMap<WorkerId, (bool, Option<String>)>;

/// A missing resident leaves the live connection status unknown.
pub(super) fn observed_connections(
    spec: &Spec,
    names: Vec<WorkerId>,
) -> Result<Option<WorkerConnections>, ApiError> {
    Ok(observed_listing(spec, names)?.map(|(connections, _)| connections))
}

/// The cores and memory each worker last reported to the coordinator.
pub(super) type WorkerResourceMap = BTreeMap<WorkerId, crate::coordinator::WorkerResources>;

pub(super) fn observed_listing(
    spec: &Spec,
    names: Vec<WorkerId>,
) -> Result<Option<(WorkerConnections, WorkerResourceMap)>, ApiError> {
    listed(resident_request(
        spec,
        super::resident::Operation::ListWorkers { names },
    ))
}

/// [`observed_listing`] on a runtime the caller keeps.
pub(super) fn observed_listing_on(
    runtime: &tokio::runtime::Runtime,
    spec: &Spec,
    names: Vec<WorkerId>,
) -> Result<Option<(WorkerConnections, WorkerResourceMap)>, ApiError> {
    listed(resident_request_on(
        runtime,
        spec,
        super::resident::Operation::ListWorkers { names },
    ))
}

fn listed(
    reply: Result<super::resident::Reply, String>,
) -> Result<Option<(WorkerConnections, WorkerResourceMap)>, ApiError> {
    match reply {
        Ok(super::resident::Reply::WorkersListed {
            observations,
            resources,
        }) => Ok(Some((observations, resources))),
        Ok(super::resident::Reply::ControlError { error }) => Err(error),
        _ => Ok(None),
    }
}

/// `8 cores, 16 GiB`; `-` for what the worker did not report.
pub(super) fn describe_resources(r: Option<&crate::coordinator::WorkerResources>) -> String {
    let cores = r
        .and_then(|r| r.cpu_cores)
        .map_or("-".to_string(), |c| format!("{c} cores"));
    let memory = r
        .and_then(|r| r.memory_bytes)
        .map_or("-".to_string(), |b| format!("{} GiB", b / (1 << 30)));
    format!("{cores}, {memory}")
}

/// List registrations even when no resident is running. Only a resident
/// observation can establish that a worker is connected or disconnected.
pub fn list_command(json: bool) -> i32 {
    let env = std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect();
    let result = registrations(&env).and_then(|entries| {
        let ids = entries
            .iter()
            .map(|entry| WorkerId::parse(&entry.id).map_err(|e| invalid(e.to_string())))
            .collect::<Result<Vec<_>, _>>()?;
        let observations = if ids.is_empty() {
            None
        } else {
            match super::context::runtime_spec(&env) {
                Ok(spec) => observed_listing(&spec, ids)?,
                Err(e) if e.code == ErrorCode::NotFound => None,
                Err(e) => return Err(e),
            }
        };
        let mut text = Vec::new();
        let mut rows = Vec::new();
        for entry in entries {
            let key = WorkerId::parse(&entry.id).map_err(|e| invalid(e.to_string()))?;
            let observed = observations.as_ref().and_then(|(m, _)| m.get(&key));
            let resources = observations.as_ref().and_then(|(_, r)| r.get(&key));
            let connection = match observed {
                Some((true, _)) => "connected",
                Some((false, _)) => "disconnected",
                None => "unknown",
            };
            let identity = observed.and_then(|(_, id)| id.as_deref());
            let kind = if entry.ephemeral {
                "ephemeral"
            } else {
                "persistent"
            };
            text.push(format!(
                "{}  {}  {}  {}  {}  {}",
                // The name a person reads; `--json` keeps the id beside it.
                entry.display_name.as_deref().unwrap_or(&entry.id),
                entry.ssh,
                kind,
                connection,
                identity.unwrap_or("-"),
                describe_resources(resources)
            ));
            let mut row = serde_json::json!({"id":entry.id, "ssh":entry.ssh, "ephemeral":entry.ephemeral,
            "connection":connection, "identity":identity,
            "cpu_cores":resources.and_then(|r| r.cpu_cores),
            "memory_bytes":resources.and_then(|r| r.memory_bytes)});
            // Only a worker that has one: `id` stays the worker's id.
            if let Some(shown) = &entry.display_name {
                row["display_name"] = shown.as_str().into();
            }
            rows.push(row);
        }
        if text.is_empty() {
            text.push("no registered workers".into());
        }
        Ok((serde_json::json!({"workers":rows}), text.join("\n")))
    });
    match result {
        Ok((value, text)) => emit(json, Ok(value), || text),
        Err(error) => emit(json, Err(error), String::new),
    }
}

/// `curl` for `--download`, found before anything else is done.
fn download_with(download: bool) -> Result<Option<crate::service::self_update::Curl>, ApiError> {
    if !download {
        return Ok(None);
    }
    crate::service::self_update::Curl::find(std::env::var_os("PATH").as_deref())
        .map(Some)
        .ok_or_else(|| {
            invalid(
                "--download needs curl on PATH; without it, name the build with --binary <path>",
            )
        })
}

/// Entry from the CLI for the wired subcommands. `None`: not wired here.
pub fn command(sub: &WorkersSub, json: bool) -> Option<i32> {
    let env: BTreeMap<String, String> = std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect();
    // A worker may be named by its id or its display name; everything below
    // works with the id.
    let names = names::load(&env);
    // The configuration does not know the local worker id; a display name
    // that is that id is said, not refused (the id is matched first).
    for problem in names.problems() {
        eprintln!("warning: {problem}");
    }
    let id_of = |name: &str| names.canonical(name).to_string();
    let exe = std::env::current_exe();
    let lifecycle_by = |name: &str, action: Lifecycle| {
        let id = id_of(name);
        let result = (|| {
            let exe = exe
                .as_ref()
                .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?;
            let spec = super::context::runtime_spec(&env)?;
            lifecycle(
                &mut SshRemote::new(&spec.cluster_key_path),
                &env,
                &spec,
                exe,
                &id,
                action,
            )
        })();
        (id, action, result)
    };
    let (id, action, result): (String, Lifecycle, Result<Status, ApiError>) = match sub {
        WorkersSub::Rename { target, new_name } => {
            let result = names::rename(&env, target, new_name);
            let text = result
                .as_ref()
                .map(names::describe_rename)
                .unwrap_or_default();
            return Some(emit(
                json,
                result.map(|r| serde_json::to_value(r).expect("serializes")),
                || text,
            ));
        }
        WorkersSub::Forget { name } => {
            let result = super::context::runtime_spec(&env).and_then(|spec| {
                // Unreadable is not known not to be an id: refused, not guessed.
                let id = names::forget_target(&names, name, |n| {
                    names::coordinator_knows(&env, n) != Some(false)
                })?;
                forget(&id, |worker| ask_resident_to_forget(&spec, worker))
            });
            let text = result.as_ref().map(describe_forget).unwrap_or_default();
            return Some(emit(
                json,
                result.map(|r| serde_json::to_value(r).expect("serializes")),
                || text,
            ));
        }
        WorkersSub::Add {
            name,
            ssh,
            install,
            move_group,
            binary,
            download,
            ephemeral,
            id,
        } => {
            let result = exe
                .as_ref()
                .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))
                .and_then(|exe| {
                    let spec = super::context::runtime_spec(&env)?;
                    let curl = download_with(*download)?;
                    add(
                        &mut SshRemote::new(&spec.cluster_key_path),
                        &env,
                        &spec,
                        exe,
                        name,
                        ssh.as_deref(),
                        AddOptions {
                            install: *install,
                            move_group: *move_group,
                            join_singleton: false,
                            ephemeral: *ephemeral,
                            binary: binary.as_deref(),
                            download: curl.as_ref().map(|c| Download(c)),
                            id: id.as_deref(),
                        },
                        reload_resident,
                    )
                })
                .map(|r| {
                    let text = match &r.resident {
                        ResidentReload::RestartRequired { reason } => {
                            format!("added worker {name}; {reason}")
                        }
                        ResidentReload::Reloaded { .. } => {
                            format!("added worker {name}; the running resident is connecting")
                        }
                        ResidentReload::NotRunning => format!("added worker {name}"),
                    };
                    (serde_json::to_value(r).expect("serializes"), text)
                });
            let text = result.as_ref().map(|(_, t)| t.clone()).unwrap_or_default();
            let unmeasured = result.as_ref().is_ok_and(|(v, _)| {
                v["workers"]
                    .as_array()
                    .is_some_and(|w| w.iter().any(|d| d.get("error").is_some()))
            });
            let code = emit(json, result.map(|(v, _)| v), || text);
            // The others were still reported; the exit status says one was not.
            return Some(if unmeasured && code == crate::cli::exit::SUCCESS {
                ErrorCode::CommunicationUnknown.exit_code()
            } else {
                code
            });
        }
        WorkersSub::Start { name } => lifecycle_by(name, Lifecycle::Start),
        WorkersSub::Drain { name } => lifecycle_by(name, Lifecycle::Drain),
        WorkersSub::RefreshEnv { name } => lifecycle_by(name, Lifecycle::RefreshEnv),
        WorkersSub::Resume { name } => lifecycle_by(name, Lifecycle::Resume),
        WorkersSub::Stop {
            name,
            cancel_running,
            all_submitters,
        } => lifecycle_by(
            name,
            Lifecycle::Stop {
                cancel_running: *cancel_running,
                all_submitters: *all_submitters,
            },
        ),
        WorkersSub::Diff { name } => {
            let result = (|| {
                let exe = exe
                    .as_ref()
                    .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?;
                let spec = super::context::runtime_spec(&env)?;
                diff_workers(
                    &mut SshRemote::new(&spec.cluster_key_path),
                    &env,
                    exe,
                    name.as_deref().map(id_of).as_deref(),
                    || crate::toolchain::envreport::collect(&spec.worker_state_dir, &spec.env),
                )
            })()
            .map(|diffs| {
                let text = render_diff(&diffs);
                (serde_json::json!({ "workers": diffs }), text)
            });
            let text = result.as_ref().map(|(_, t)| t.clone()).unwrap_or_default();
            let unmeasured = result.as_ref().is_ok_and(|(v, _)| {
                v["workers"]
                    .as_array()
                    .is_some_and(|w| w.iter().any(|d| d.get("error").is_some()))
            });
            let code = emit(json, result.map(|(v, _)| v), || text);
            // The others were still reported; the exit status says one was not.
            return Some(if unmeasured && code == crate::cli::exit::SUCCESS {
                ErrorCode::CommunicationUnknown.exit_code()
            } else {
                code
            });
        }
        WorkersSub::Sync { name, project } => {
            let name = &id_of(name);
            // Ctrl-C while an install is waited for lets go of it on the worker.
            let _interrupt = warmup::interrupt::Guard::new();
            // Without `--project`, the project in the current directory, when
            // it is one (spec 22.1).
            let project = project
                .clone()
                .or_else(|| is_project(Path::new(".")).then(|| ".".to_string()));
            let result = (|| {
                let exe = exe
                    .as_ref()
                    .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?;
                let spec = super::context::runtime_spec(&env)?;
                let read = project
                    .as_deref()
                    .map(|dir| read_project_setup(Path::new(dir)))
                    .transpose()?;
                let (requirements, skipped) = read.unzip();
                for line in skipped.iter().flatten() {
                    eprintln!("warning: {line}");
                }
                sync_worker(
                    &mut SshRemote::new(&spec.cluster_key_path),
                    &env,
                    exe,
                    name,
                    || crate::toolchain::envreport::collect(&spec.worker_state_dir, &spec.env),
                    requirements.as_deref(),
                    &mut warmup::ResidentWarmup::new(spec.clone()),
                )
            })()
            .map(|done| {
                let text = render_sync_with_notices(&done, project.is_some());
                (serde_json::to_value(&done).expect("serializes"), text)
            });
            let text = result.as_ref().map(|(_, t)| t.clone()).unwrap_or_default();
            let interrupted = matches!(&result, Err(e) if e.code == ErrorCode::Signal);
            let code = emit(json, result.map(|(v, _)| v), || text);
            // What a shell reports for a command ended by Ctrl-C.
            return Some(if interrupted { 130 } else { code });
        }
        WorkersSub::Upgrade {
            name,
            binary,
            download,
        } => {
            let curl = match download_with(*download) {
                Ok(curl) => curl,
                Err(error) => return Some(emit(json, Err(error), String::new)),
            };
            return Some(upgrade::command(
                &id_of(name),
                binary.as_deref(),
                curl.as_ref().map(|c| Download(c)),
                json,
                &env,
                exe,
            ));
        }
    };
    let text = result
        .as_ref()
        .map(|status| describe(names.label(&id), action, status))
        .unwrap_or_default();
    Some(emit(
        json,
        result.map(|s| serde_json::to_value(s).expect("serializes")),
        || text,
    ))
}

pub mod names;
pub mod target;
pub mod upgrade;
pub mod warmup;

/// A rendezvous for tests: every caller waits until `need` of them are
/// inside, so a run that asks one at a time fails instead of passing.
#[cfg(test)]
pub(crate) mod meeting {
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::Duration;

    pub struct Gate {
        need: usize,
        inside: Mutex<usize>,
        changed: Condvar,
    }
    impl Gate {
        pub fn new(need: usize) -> Arc<Self> {
            Arc::new(Gate {
                need,
                inside: Mutex::new(0),
                changed: Condvar::new(),
            })
        }
        /// Wait for the others; `Err` when they did not come together.
        pub fn meet(&self) -> Result<(), String> {
            let mut inside = self.inside.lock().unwrap();
            *inside += 1;
            self.changed.notify_all();
            let (_inside, wait) = self
                .changed
                .wait_timeout_while(inside, Duration::from_secs(10), |n| *n < self.need)
                .unwrap();
            if wait.timed_out() {
                Err("the others were never asked at the same time".into())
            } else {
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests;
