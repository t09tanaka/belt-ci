//! Private worker-local profiles. No submitted project can supply this file.
use super::capability::{
    valid_name, valid_version, DetectedInstall, DetectedRustup, ToolObservation,
    WorkerCapabilities, FEATURES, MAX_DETECTED_RUSTUP, TOOLS,
};
use crate::ids::Digest;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

const MAX_PROFILE_BYTES: u64 = 64 * 1024;
const MAX_PROBE_BYTES: u64 = 8192;
const PROBE_TIMEOUT: Duration = Duration::from_millis(300);
/// How many tools a report probes at a time. Few enough that the calls do
/// not crowd each other past their own deadline.
const PROBE_PARALLELISM: usize = 4;
/// Startup only. One call may take `call`; a call that timed out is repeated
/// while the tool has attempts left and the shared `total` has time left, and
/// a repeat ends with that time. The first call of a tool never gets less than
/// the live 300ms, so the wait is bounded by `total` plus 300ms for each of
/// the fixed calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct StartupProbes {
    call: Duration,
    total: Duration,
    attempts: u32,
}
const STARTUP_PROBES: StartupProbes = StartupProbes {
    call: Duration::from_millis(2_000),
    total: Duration::from_millis(5_000),
    attempts: 3,
};
/// The shared clock of one startup measurement.
struct StartupClock {
    limits: StartupProbes,
    started: Instant,
}
impl StartupClock {
    fn start(limits: StartupProbes) -> Self {
        Self {
            limits,
            started: Instant::now(),
        }
    }
    fn remaining(&self) -> Duration {
        self.limits.total.saturating_sub(self.started.elapsed())
    }
    /// A first call: never less than the live deadline.
    fn call_deadline(&self) -> Duration {
        self.repeat_deadline().max(PROBE_TIMEOUT)
    }
    /// A repeated call ends with the shared time.
    fn repeat_deadline(&self) -> Duration {
        self.remaining().min(self.limits.call)
    }
}
/// Why a fixed probe produced no output. Only a timeout may be repeated: a
/// failed or unparsable probe is already a determinate answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProbeMiss {
    TimedOut,
    Failed,
}
const PROBE_DIR_PREFIX: &str = "belt-tool-probe-";
const PREPARATION_SNAPSHOT_TTL_MS: u64 = 5_000;
/// The measured profile that answers toolchain questions is measured again,
/// in the background, once it is this old. A changed tool file or rustup
/// toolchain list is drift and is measured at once.
const RESOLUTION_REFRESH: Duration = Duration::from_secs(30);
/// The profile a task is accepted against is answered from the cache while
/// its tool files are unchanged and it is younger than this, even while it
/// is measured again in the background (stale-while-revalidate); older, it
/// is measured again before the answer. The bound for a version that
/// changes without any tool file on PATH changing (a shim that reads its
/// version from a file elsewhere) when the background measurement cannot
/// finish, such as one that stopped part-way.
const RESOLUTION_MAX_AGE: Duration = Duration::from_secs(10 * 60);
// Tool discovery must not bootstrap a manager-selected tool behind admission.
const INSTALL_GUARDS: &[(&str, &str)] = &[
    ("COREPACK_ENABLE_NETWORK", "0"),
    ("COREPACK_ENABLE_AUTO_PIN", "0"),
    ("COREPACK_DEFAULT_TO_LATEST", "0"),
    ("COREPACK_ENABLE_DOWNLOAD_PROMPT", "0"),
    ("RUSTUP_AUTO_INSTALL", "0"),
    ("MISE_AUTO_INSTALL", "false"),
];
// `XDG_STATE_HOME` decides (with `HOME`) which task-traffic-controller ledger
// a nested CLI uses, `XDG_CONFIG_HOME` which configuration, and
// `TASK_TRAFFIC_CONTROLLER_NESTED` how it nests: a command keeps the worker's
// value of each, set or unset. They say where the scope is, not what the
// toolchain is: they are kept apart from `env`, outside the profile digest,
// the fingerprint and the activation of an execution binding.
use crate::config::traffic::is_step_env as scope_env;
fn protected_env(key: &str) -> bool {
    matches!(key, "PATH" | "SHELL" | "HOME" | "TMPDIR")
        || scope_env(key)
        || INSTALL_GUARDS.iter().any(|(name, _)| *name == key)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileFile {
    schema_version: u32,
    active: String,
    profiles: BTreeMap<String, Definition>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    path: Vec<PathBuf>,
    shell: PathBuf,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    allowed_env: BTreeSet<String>,
    #[serde(default)]
    required_tools: BTreeSet<String>,
    #[serde(default)]
    secret_refs: BTreeMap<String, String>,
    cache_namespace: String,
}
/// Retained for the resident lifetime. Changes require operator drain/restart.
#[derive(Clone)]
pub struct Profile {
    embedded_bin: Option<PathBuf>,
    explicit_allowlist: bool,
    name: String,
    definition: Definition,
    env: BTreeMap<String, String>,
    digest: Digest,
    /// The scope variables every command gets on top of `env`
    /// (`config::traffic::step_env`). Not hashed.
    scope_env: BTreeMap<String, String>,
    report_identity: Arc<Mutex<Option<ReportIdentity>>>,
    completed_report: Arc<Mutex<Option<CompletedReport>>>,
    report_sequence: Arc<AtomicU64>,
    /// What each detected rustup toolchain answered, by name, with the file
    /// identities it answered for: unchanged files are not probed again.
    rustup_seen: Arc<Mutex<BTreeMap<String, (RustupFiles, DetectedRustup)>>>,
    /// The same for each detected install, by tool and `bin` directory.
    installs_seen: Arc<Mutex<InstallsSeen>>,
    /// The live deadline of one fixed call; only tests that are not about the
    /// deadline replace it.
    probe_timeout: Duration,
    /// The measured profile toolchain questions are answered from.
    resolution: Arc<Mutex<Option<Resolution>>>,
    /// Overlapping inspect and hello requests share the probe in progress.
    live_report: Arc<Mutex<Weak<OnceLock<WorkerCapabilities>>>>,
    refreshing: Arc<std::sync::atomic::AtomicBool>,
    /// Held by a caller that measures now: callers that find the profile
    /// stale at the same moment wait for that one measurement and use it.
    measuring: Arc<Mutex<()>>,
    /// The measurements [`Self::answer_measured`] made.
    #[cfg(test)]
    measurements: Arc<AtomicU64>,
    /// The required tools as `load` measured them: the first startup
    /// measurement takes these instead of calling the same tools again.
    loaded: Arc<Mutex<BTreeMap<String, ToolObservation>>>,
    /// The PATH directories (and CARGO_HOME/bin) the last measurement could
    /// not list in time: their tools are not offered.
    unreadable_path: Arc<Mutex<Vec<PathBuf>>>,
}

/// A determinate measurement: startup probes, and a tool that gave no answer
/// keeps what it answered before (`held`).
#[derive(Clone)]
struct Resolution {
    report: WorkerCapabilities,
    files: Digest,
    measured: Instant,
    held: Vec<String>,
}

/// `next`, where a tool that is no longer `Available` only because its
/// probe ran out of time (`timed_out`) keeps the `Available` of `previous`.
/// Any answer, a new version, an absent or failing tool, replaces it. The
/// names kept are returned.
fn settle(
    previous: Option<&WorkerCapabilities>,
    mut next: WorkerCapabilities,
    timed_out: &[String],
) -> (WorkerCapabilities, Vec<String>) {
    let mut held = Vec::new();
    if let Some(previous) = previous {
        for (tool, observed) in next.tools.iter_mut() {
            if matches!(observed, ToolObservation::Unknown) && timed_out.contains(tool) {
                if let Some(before @ ToolObservation::Available { .. }) = previous.tools.get(tool) {
                    *observed = before.clone();
                    held.push(tool.clone());
                }
            }
        }
    }
    (next, held)
}

#[derive(Clone)]
struct CompletedReport {
    sequence: u64,
    boot: String,
    finished_ms: u64,
    files: Digest,
    report: WorkerCapabilities,
}

#[derive(Clone)]
struct ReportIdentity {
    files: Digest,
    context: Digest,
    fingerprint: Digest,
    tools: BTreeMap<String, ToolObservation>,
    /// The rustup toolchains of the first report. Later reports look at
    /// these only: a toolchain installed after it is not used before a
    /// restart, and one removed or changed is drift.
    rustup: Vec<DetectedRustup>,
    /// The same for the installs of the user's version managers.
    installs: Vec<DetectedInstall>,
}

impl std::fmt::Debug for Profile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Profile")
            .field("name", &self.name)
            .field("digest", &self.digest)
            .field("env_keys", &self.env.keys().collect::<Vec<_>>())
            .finish()
    }
}
impl Profile {
    pub fn load(state: &Path, retained: &BTreeMap<String, String>) -> Result<Self, String> {
        let path = state.join("profiles.toml");
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
            .open(&path)
        {
            Ok(file) => Some(file),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => return Err("cannot open private worker profiles.toml".into()),
        };
        let explicit_allowlist = file.is_some();
        let (name, definition, env) = if let Some(mut file) = file {
            let metadata = file
                .metadata()
                .map_err(|_| "cannot inspect worker profile")?;
            // The open descriptor, not a second path lookup, is the authority.
            if !metadata.is_file()
                || metadata.uid() != rustix::process::geteuid().as_raw()
                || metadata.permissions().mode() & 0o077 != 0
                || metadata.len() > MAX_PROFILE_BYTES
            {
                return Err(
                    "worker profiles.toml must be an owned private bounded regular file".into(),
                );
            }
            let mut text = String::new();
            file.by_ref()
                .take(MAX_PROFILE_BYTES + 1)
                .read_to_string(&mut text)
                .map_err(|_| "cannot read worker profiles")?;
            if text.len() as u64 > MAX_PROFILE_BYTES {
                return Err("worker profiles.toml exceeds size limit".into());
            }
            let mut parsed: ProfileFile =
                toml::from_str(&text).map_err(|_| "invalid worker profiles.toml")?;
            if parsed.schema_version != 1
                || parsed.profiles.len() > 32
                || !valid_name(&parsed.active)
            {
                return Err("invalid worker profile schema or active name".into());
            }
            let definition = parsed
                .profiles
                .remove(&parsed.active)
                .ok_or("active worker profile is undefined")?;
            let mut env: BTreeMap<_, _> = retained
                .iter()
                .filter(|(k, _)| {
                    !scope_env(k)
                        && (definition.allowed_env.contains(*k)
                            || matches!(k.as_str(), "HOME" | "TMPDIR"))
                })
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            for (k, v) in &definition.env {
                if !definition.allowed_env.contains(k) || protected_env(k) {
                    return Err(
                        "profile env must use explicitly allowed nonreserved constants".into(),
                    );
                }
                env.insert(k.clone(), v.clone());
            }
            (parsed.active, definition, env)
        } else {
            let path = retained
                .get("PATH")
                .ok_or("retained worker environment requires PATH")?;
            let shell = PathBuf::from(
                retained
                    .get("SHELL")
                    .map(String::as_str)
                    .unwrap_or("/bin/bash"),
            );
            // Everything the worker kept, but the scope variables.
            let toolchain: BTreeMap<String, String> = retained
                .iter()
                .filter(|(k, _)| !scope_env(k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let definition = Definition {
                path: std::env::split_paths(path).collect(),
                shell,
                env: BTreeMap::new(),
                allowed_env: toolchain.keys().cloned().collect(),
                required_tools: BTreeSet::new(),
                secret_refs: BTreeMap::new(),
                cache_namespace: "default".into(),
            };
            ("default".into(), definition, toolchain)
        };
        let scope = crate::config::traffic::step_env(retained);
        Self::new(name, definition, env, scope, explicit_allowlist)
    }
    fn new(
        name: String,
        definition: Definition,
        mut env: BTreeMap<String, String>,
        scope_env: BTreeMap<String, String>,
        explicit_allowlist: bool,
    ) -> Result<Self, String> {
        if !definition.secret_refs.is_empty() {
            return Err(
                "profile secret_refs are unsupported until a safe local provider is configured"
                    .into(),
            );
        }
        if definition.path.is_empty()
            || definition.path.len() > 64
            || definition.path.iter().any(|p| !p.is_absolute())
            || !definition.shell.is_absolute()
            || !executable(&definition.shell)
            || !valid_name(&definition.cache_namespace)
            || definition
                .required_tools
                .iter()
                .any(|t| !TOOLS.contains(&t.as_str()))
            || definition.allowed_env.len() > 256
            || env.len() > 256
            || env.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>() > 65536
            || env.iter().chain(&scope_env).any(|(k, v)| {
                k.is_empty()
                    || k.len() > 128
                    || k.contains(['=', '\0'])
                    || v.len() > 16384
                    || v.contains('\0')
            })
        {
            return Err("invalid worker profile paths, shell, tool or environment".into());
        }
        // Shell is an explicit executable, never a login shell or sourced rc file.
        if !matches!(
            definition.shell.file_name().and_then(|v| v.to_str()),
            Some("bash" | "sh" | "zsh")
        ) {
            return Err("worker profile shell must be bash, sh or zsh".into());
        }
        let path = std::env::join_paths(&definition.path).map_err(|_| "invalid profile PATH")?;
        env.insert(
            "PATH".into(),
            path.into_string()
                .map_err(|_| "profile PATH must be UTF-8")?,
        );
        env.insert(
            "SHELL".into(),
            definition
                .shell
                .to_str()
                .ok_or("profile shell must be UTF-8")?
                .into(),
        );
        for (key, value) in INSTALL_GUARDS {
            env.insert((*key).into(), (*value).into());
        }
        if env.len() > 256 || env.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>() > 65536 {
            return Err("effective worker profile environment exceeds bounds".into());
        }
        let bytes = serde_json::to_vec(&(1u32, &name, &definition, &env, explicit_allowlist))
            .map_err(|_| "cannot hash worker profile")?;
        let digest = Digest::of_bytes(&bytes);
        let profile = Self {
            embedded_bin: None,
            explicit_allowlist,
            name,
            definition,
            env,
            scope_env,
            digest,
            report_identity: Arc::new(Mutex::new(None)),
            completed_report: Arc::new(Mutex::new(None)),
            report_sequence: Arc::new(AtomicU64::new(0)),
            rustup_seen: Arc::new(Mutex::new(BTreeMap::new())),
            installs_seen: Arc::new(Mutex::new(BTreeMap::new())),
            probe_timeout: PROBE_TIMEOUT,
            resolution: Arc::new(Mutex::new(None)),
            live_report: Arc::default(),
            refreshing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            measuring: Arc::default(),
            #[cfg(test)]
            measurements: Arc::default(),
            loaded: Arc::new(Mutex::new(BTreeMap::new())),
            unreadable_path: Arc::new(Mutex::new(Vec::new())),
        };
        // Loading is part of startup: a cold required tool gets the startup
        // deadline and repeats, and is refused only once it stays undetermined.
        let mut stuck = Vec::new();
        let required = profile.startup_probes_noting(
            profile.definition.required_tools.iter().map(String::as_str),
            STARTUP_PROBES,
            &mut stuck,
        );
        for (tool, observed) in &required {
            if !matches!(observed, ToolObservation::Available { .. }) {
                // A call that never returned names the file it was stuck on.
                let path = match (stuck.contains(tool), profile.tool_path(tool)) {
                    (true, Some(path)) => format!(" ({} did not answer in time)", path.display()),
                    _ => String::new(),
                };
                return Err(format!(
                    "required worker profile tool {tool} unavailable{path}"
                ));
            }
        }
        if let Ok(mut loaded) = profile.loaded.lock() {
            *loaded = required;
        }
        Ok(profile)
    }
    pub(crate) fn with_embedded_bin(mut self, bin: PathBuf) -> Result<Self, String> {
        let path = crate::workspace::embedded::prepend(&bin, &self.env["PATH"])?;
        self.env.insert("PATH".into(), path);
        self.embedded_bin = Some(bin);
        self.live_report = Arc::default();
        Ok(self)
    }
    /// The per-version tool-bin directory kept first on every command PATH.
    pub(crate) fn embedded_bin(&self) -> Option<&Path> {
        self.embedded_bin.as_deref()
    }
    /// The absolute PATH directories the profile executes with.
    pub fn path_dirs(&self) -> &[PathBuf] {
        &self.definition.path
    }
    pub fn required_tools(&self) -> &BTreeSet<String> {
        &self.definition.required_tools
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The toolchain environment: what the digest, the fingerprint and an
    /// execution binding's activation are made from. A command also gets
    /// [`Profile::scope_environment`].
    pub fn environment(&self) -> &BTreeMap<String, String> {
        &self.env
    }
    /// The variables that tell a command's own task-traffic-controller which
    /// scope to use and how to nest: the worker's, on top of everything.
    pub fn scope_environment(&self) -> &BTreeMap<String, String> {
        &self.scope_env
    }
    /// What the worker's own helpers run with (tool probes, git, the
    /// workspace tools): the toolchain environment and the scope variables,
    /// as a command without an environment of its own gets them. A tool that
    /// reads `XDG_CONFIG_HOME` answers a probe as it will answer in a step.
    pub fn host_environment(&self) -> BTreeMap<String, String> {
        let mut env = self.env.clone();
        env.extend(self.scope_env.clone());
        env
    }
    pub fn execution_environment(
        &self,
        extra: &BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, String>, String> {
        let own = |key: &str| self.scope_env.get(key).or_else(|| self.env.get(key));
        if extra.iter().any(|(key, value)| {
            (self.explicit_allowlist
                && !self.definition.allowed_env.contains(key)
                && !protected_env(key))
                || protected_env(key)
                    && own(key) != Some(value)
                    && !(key == "PATH"
                        && self.embedded_bin.is_some()
                        && std::env::split_paths(value).eq(self.definition.path.iter().cloned()))
        }) {
            return Err(
                "command env is outside the active profile allowlist or changes protected environment"
                    .into(),
            );
        }
        let mut env = self.host_environment();
        // Protected values may repeat the configured profile. Keep the effective
        // worker value, including its private helper directory.
        env.extend(
            extra
                .iter()
                .filter(|(k, _)| !protected_env(k))
                .map(|(k, v)| (k.clone(), v.clone())),
        );
        Ok(env)
    }
    /// The environment of one command: [`Profile::execution_environment`],
    /// or with an execution binding its activation and `extra`. Either way
    /// the scope variables are the worker's present ones: the activation
    /// does not hold them, and a binding accepted before they changed (or
    /// before the worker carried them at all) stays valid.
    pub fn command_environment(
        &self,
        binding: Option<&super::contract::ExecutionBinding>,
        extra: &BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, String>, String> {
        let unbound = self.execution_environment(extra)?;
        let Some(binding) = binding else {
            return Ok(unbound);
        };
        // Checked against the worker's values above; the activation has none.
        let mut own: BTreeMap<String, String> = extra
            .iter()
            .filter(|(k, _)| !scope_env(k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if let (Some(bin), Some(given), Some(bound)) = (
            &self.embedded_bin,
            own.get("PATH"),
            binding.activation.environment.get("PATH"),
        ) {
            if crate::workspace::embedded::prepend(bin, given)?
                == crate::workspace::embedded::prepend(bin, bound)?
            {
                own.remove("PATH");
            }
        }
        let mut env =
            crate::workspace::embedded::activated(self.embedded_bin.as_deref(), binding, &own)?;
        crate::config::traffic::apply_step_env(&mut env, &self.scope_env);
        Ok(env)
    }
    pub fn shell(&self) -> &Path {
        &self.definition.shell
    }
    pub fn definition_digest(&self) -> &Digest {
        &self.digest
    }
    /// Fixed probes, measured in the same cleared environment as execution.
    /// Profile loading probes required tools; reports additionally probe the
    /// registered optional tools, bounded to 14 fixed calls ×
    /// 300ms, and no source command or script can be supplied over the wire.
    pub fn report(&self) -> WorkerCapabilities {
        let flight = {
            let mut slot = self.live_report.lock().unwrap_or_else(|e| e.into_inner());
            match slot.upgrade() {
                Some(current) if current.get().is_none() => current,
                _ => {
                    let next = Arc::new(OnceLock::new());
                    *slot = Arc::downgrade(&next);
                    next
                }
            }
        };
        flight.get_or_init(|| self.measured_report(None)).clone()
    }
    /// Measure every tool to a determinate answer before publishing the
    /// resident baseline, so a cold native launcher is not recorded as unknown
    /// and then taken for drift when it later answers. One call may take 2s;
    /// only a call that timed out is repeated, after every tool had its first
    /// call, at most 3 times per tool within one shared 5s. The rustup (8s)
    /// and install (8s) detections run beside the tool calls, and the
    /// required tools `load` measured are not called again: the wait is the
    /// longest of the three, not their sum.
    /// A tool that is absent, fails, or still times out stays
    /// unavailable/unknown and does not prevent unconstrained shell work; if it
    /// answers after this baseline, that is drift.
    pub fn startup_report(&self) -> WorkerCapabilities {
        self.remeasure().0
    }
    /// The directories the last measurement could not list in time (spec
    /// 22.1): a macOS privacy prompt, or a hung file system. Their tools are
    /// not offered.
    pub fn unreadable_path_dirs(&self) -> Vec<PathBuf> {
        self.unreadable_path
            .lock()
            .map(|v| v.clone())
            .unwrap_or_default()
    }
    /// The measured profile toolchain questions are answered from, and the
    /// tools in it that kept an earlier answer because the last measurement
    /// got none. No tool is probed per question: the last determinate
    /// measurement answers while the tool files and the rustup toolchains
    /// are unchanged; once it is [`RESOLUTION_REFRESH`] old it still answers
    /// and is measured again in the background. Without one, or after drift,
    /// it is measured now (at most the startup bound).
    pub(crate) fn measured_profile(&self) -> (WorkerCapabilities, Vec<String>) {
        self.answer_measured(false)
    }
    /// What admission and toolchain activation check a task against: the
    /// same measured profile, so a task's start probes no tool. It is
    /// measured again now, with the startup bounds, only on a drift signal
    /// (a tool file or the rustup toolchains changed) or once it is
    /// [`RESOLUTION_MAX_AGE`] old. Once it is [`RESOLUTION_REFRESH`] old it
    /// still answers at once and is measured again in the background, so a
    /// version that changes behind an unchanged tool file is seen by the
    /// tasks accepted after that measurement; a tool whose calls all ran
    /// out of time keeps the version measured before.
    pub(crate) fn accepted_profile(&self) -> (WorkerCapabilities, Vec<String>) {
        self.answer_measured(true)
    }
    /// `measured_profile`, or with `stale_now` the `accepted_profile`.
    fn answer_measured(&self, stale_now: bool) -> (WorkerCapabilities, Vec<String>) {
        if let Some(answer) = self.usable_measurement(stale_now) {
            return answer;
        }
        // One measurement for every caller that found it stale: the one
        // that waited here looks again, and a measurement that finished
        // meanwhile (after it found the profile stale) answers it.
        let _one = self.measuring.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(answer) = self.usable_measurement(stale_now) {
            return answer;
        }
        #[cfg(test)]
        self.measurements.fetch_add(1, Ordering::SeqCst);
        let (_, measured) = self.remeasure();
        (measured.report, measured.held)
    }
    /// The cached measurement, when it may answer as it is.
    fn usable_measurement(&self, stale_now: bool) -> Option<(WorkerCapabilities, Vec<String>)> {
        let current = self.drift_identity();
        let cached = self.resolution.lock().ok().and_then(|slot| slot.clone())?;
        if cached.files != current || stale_now && cached.measured.elapsed() >= RESOLUTION_MAX_AGE {
            return None;
        }
        if cached.measured.elapsed() >= RESOLUTION_REFRESH {
            self.refresh_in_background();
        }
        Some((cached.report, cached.held))
    }
    /// The report hello and inspect send: the measured profile, with no
    /// tool probed on the request path. A worker is asked for it on every
    /// coordinator tick, within the same budget as the renewals of its
    /// leases; a probe of every tool (a process and a full flush each) on a
    /// loaded machine can use that budget up. The measurement answers while
    /// the tool files are unchanged; once it is [`RESOLUTION_REFRESH`] old it
    /// still answers and is measured again in the background. After drift
    /// (a tool file or the rustup toolchains changed) the answer is `None`
    /// and the measurement starts in the background: a later request sends
    /// it. Only a profile that was never measured (a resident measures it at
    /// its start) is measured here, once, with the startup bounds.
    pub(crate) fn published_profile(&self) -> Option<WorkerCapabilities> {
        let current = self.drift_identity();
        let cached = self.resolution.lock().ok().and_then(|slot| slot.clone());
        match cached {
            Some(cached) if cached.files == current => {
                if cached.measured.elapsed() >= RESOLUTION_REFRESH {
                    self.refresh_in_background();
                }
                Some(cached.report)
            }
            Some(_) => {
                self.refresh_in_background();
                None
            }
            None => Some(self.remeasure().1.report),
        }
    }
    /// One measurement at a time, on a thread of its own.
    fn refresh_in_background(&self) {
        if self.refreshing.swap(true, Ordering::SeqCst) {
            return;
        }
        /// Lets the next refresh start however this one ends: a
        /// measurement that panics does not leave the flag set for good.
        struct Done(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for Done {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        let profile = self.clone();
        std::thread::spawn(move || {
            let _done = Done(profile.refreshing.clone());
            profile.remeasure();
        });
    }
    /// The published measurement, and what toolchain questions are
    /// answered from.
    fn remeasure(&self) -> (WorkerCapabilities, Resolution) {
        let files = self.drift_identity();
        let mut timed_out = Vec::new();
        let report = self.measured_report_noting(Some(STARTUP_PROBES), &mut timed_out);
        let mut slot = match self.resolution.lock() {
            Ok(slot) => slot,
            Err(poisoned) => poisoned.into_inner(),
        };
        let (settled, held) = settle(slot.as_ref().map(|r| &r.report), report.clone(), &timed_out);
        let measured = Resolution {
            report: settled,
            files,
            measured: Instant::now(),
            held,
        };
        *slot = Some(measured.clone());
        (report, measured)
    }
    /// What a measurement depends on that can change without a probe: the
    /// tool files and the rustup toolchain directory.
    fn drift_identity(&self) -> Digest {
        let toolchains = self
            .rustup_home()
            .and_then(|home| fs::metadata(home.join("toolchains")).ok())
            .map(|m| {
                (
                    m.ino(),
                    m.mtime(),
                    m.mtime_nsec(),
                    m.ctime(),
                    m.ctime_nsec(),
                )
            });
        Digest::of_bytes(
            &serde_json::to_vec(&(self.executable_identity(), toolchains))
                .expect("drift identity serializes"),
        )
    }
    fn measured_report(&self, startup: Option<StartupProbes>) -> WorkerCapabilities {
        self.measured_report_noting(startup, &mut Vec::new())
    }
    /// The same, adding to `timed_out` the tools whose startup probes all
    /// ran out of time.
    fn measured_report_noting(
        &self,
        startup: Option<StartupProbes>,
        timed_out: &mut Vec<String>,
    ) -> WorkerCapabilities {
        let files_before = self.executable_identity();
        let call = match startup {
            Some(limits) => limits.call,
            None => self.probe_timeout,
        };
        // The three stages have their own deadlines and share nothing but
        // locks taken briefly: they run side by side, so the wait is the
        // longest stage, not their sum.
        let (tools, rustup, installs) = std::thread::scope(|scope| {
            let rustup = scope.spawn(|| self.detect_rustup(call));
            let installs = scope.spawn(|| self.detect_installs(call));
            let tools: BTreeMap<_, _> = match startup {
                Some(limits) => {
                    let mut known = self
                        .loaded
                        .lock()
                        .map(|mut loaded| std::mem::take(&mut *loaded))
                        .unwrap_or_default();
                    let rest = TOOLS.iter().copied().filter(|t| !known.contains_key(*t));
                    let probed = self.startup_probes_noting(rest, limits, timed_out);
                    known.retain(|tool, _| TOOLS.contains(&tool.as_str()));
                    known.extend(probed);
                    known
                }
                None => self.probe_all(),
            };
            (
                tools,
                rustup.join().unwrap_or_default(),
                installs.join().unwrap_or_default(),
            )
        });
        let os = match std::env::consts::OS {
            "macos" => "macos",
            other => other,
        }
        .to_string();
        let arch = match std::env::consts::ARCH {
            "aarch64" => "aarch64",
            other => other,
        }
        .to_string();
        let shell_identity = fs::canonicalize(&self.definition.shell)
            .ok()
            .and_then(|path| {
                fs::metadata(&path)
                    .ok()
                    .map(|m| (path, m.ino(), m.len(), m.mtime(), m.mtime_nsec()))
            });
        // The `cargo-*` of the user's CARGO_HOME/bin that is not on the
        // profile PATH: cargo finds it there for `cargo <name>` (spec 22.1),
        // so the job uses it and its file identity is part of the profile.
        let cargo_home = self.cargo_home_tools();
        let mut context_bytes = serde_json::to_vec(&(
            &shell_identity,
            &self.digest,
            &os,
            &arch,
            rustix::process::geteuid().as_raw(),
        ))
        .expect("profile context serializes");
        // A worker without such tools keeps the identity it had.
        if !cargo_home.is_empty() {
            context_bytes.extend(serde_json::to_vec(&cargo_home).expect("cargo home serializes"));
        }
        let context = Digest::of_bytes(&context_bytes);
        let mut bytes = serde_json::to_vec(&(
            &shell_identity,
            &self.digest,
            &os,
            &arch,
            rustix::process::geteuid().as_raw(),
            &tools,
        ))
        .expect("profile report serializes");
        // A worker without detected toolchains keeps the identity it had.
        if !rustup.is_empty() {
            bytes.extend(serde_json::to_vec(&rustup).expect("rustup serializes"));
        }
        if !installs.is_empty() {
            bytes.extend(serde_json::to_vec(&installs).expect("installs serialize"));
        }
        if !cargo_home.is_empty() {
            bytes.extend(serde_json::to_vec(&cargo_home).expect("cargo home serializes"));
        }
        let files = self.executable_identity();
        let observed_fingerprint = Digest::of_bytes(
            &serde_json::to_vec(&(&bytes, &files_before, &files))
                .expect("profile identity serializes"),
        );
        // Probe failure is a current capability observation, not proof that the
        // execution profile changed. Keep the startup identity only while the
        // executable files and every positive observation still agree. Never
        // substitute a remembered success into the published tools map.
        let profile_fingerprint = match self.report_identity.lock() {
            Ok(mut retained) => {
                let baseline = retained.get_or_insert_with(|| ReportIdentity {
                    files: files.clone(),
                    context: context.clone(),
                    fingerprint: observed_fingerprint.clone(),
                    tools: tools.clone(),
                    rustup: rustup.clone(),
                    installs: installs.clone(),
                });
                let unchanged = files_before == files
                    && baseline.rustup == rustup
                    && baseline.installs == installs
                    && baseline.files == files
                    && baseline.context == context
                    && tools.iter().all(|(tool, observed)| {
                        baseline.tools.get(tool).is_some_and(|initial| {
                            observed == initial
                                || matches!(
                                    (initial, observed),
                                    (ToolObservation::Available { .. }, ToolObservation::Unknown)
                                )
                        })
                    });
                if unchanged {
                    baseline.fingerprint.clone()
                } else {
                    // Domain separation also invalidates drift if the raw
                    // observation happens to equal the original report again.
                    Digest::of_bytes(
                        &serde_json::to_vec(&("profile_drift", &observed_fingerprint))
                            .expect("profile drift serializes"),
                    )
                }
            }
            Err(_) => Digest::of_bytes(b"profile identity unavailable"),
        };
        let report = WorkerCapabilities {
            disk_free_bytes: None,
            resource_budget: None,
            cpu_cores: host_cores(),
            memory_bytes: host_memory_bytes(),
            schema_version: 1,
            os,
            arch,
            profile: self.name.clone(),
            profile_digest: self.digest.clone(),
            execution_uid: rustix::process::geteuid().as_raw(),
            protocol_versions: vec![1],
            profile_fingerprint,
            tools,
            // The engine's feature is the agent's live observation.
            features: FEATURES
                .iter()
                .filter(|v| **v != super::capability::DOCKER_ENGINE_FEATURE)
                .map(|v| v.to_string())
                .collect(),
            rustup,
            installs,
            path_tools: {
                let listed = path_tools(&self.definition.path);
                if let Ok(mut slot) = self.unreadable_path.lock() {
                    slot.extend(listed.unreadable);
                }
                let mut names = listed.names;
                names.extend(cargo_home.iter().map(|(name, _)| name.clone()));
                names.sort();
                names.dedup();
                names.truncate(super::capability::MAX_PATH_TOOLS);
                names
            },
        };
        // The replacement try_update name requires Rust 1.95; keep the 1.89 MSRV.
        #[allow(deprecated)]
        let sequence = self
            .report_sequence
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_add(1))
            .ok()
            .and_then(|v| v.checked_add(1));
        let completed = crate::platform::boot_id()
            .filter(|_| files_before == files && sequence.is_some())
            .map(|boot| CompletedReport {
                sequence: sequence.expect("filtered sequence"),
                boot,
                finished_ms: crate::platform::monotonic_ms(),
                files,
                report: report.clone(),
            });
        if let Ok(mut slot) = self.completed_report.lock() {
            *slot = completed;
        }
        report
    }

    /// How many reports were measured so far: one per measurement, whether
    /// or not each probe answered in time.
    #[cfg(test)]
    pub(crate) fn measurements(&self) -> u64 {
        self.report_sequence.load(Ordering::SeqCst)
    }

    /// Consume only: never probes, renews the stamp, or changes admission reports.
    /// The last completed report, if it was measured for `expected`. Nothing
    /// is probed; there is none before the first report completes.
    pub(crate) fn last_report(&self, expected: &Digest) -> Option<WorkerCapabilities> {
        let slot = self.completed_report.lock().ok()?;
        let snapshot = slot.as_ref()?;
        (&snapshot.report.profile_fingerprint == expected).then(|| snapshot.report.clone())
    }
    pub(crate) fn preparation_snapshot(
        &self,
        expected: &Digest,
    ) -> Option<(
        WorkerCapabilities,
        crate::setup::preparation_probe::ProfileSample,
    )> {
        let snapshot = self.completed_report.lock().ok()?.clone()?;
        let boot = crate::platform::boot_id()?;
        let now = crate::platform::monotonic_ms();
        let report = self.preparation_snapshot_at(&snapshot, expected, &boot, now)?;
        let finished = crate::platform::monotonic_ms();
        if finished < now
            || finished.checked_sub(snapshot.finished_ms)? > PREPARATION_SNAPSHOT_TTL_MS
            || crate::platform::boot_id().as_deref() != Some(snapshot.boot.as_str())
        {
            return None;
        }
        Some((
            report,
            crate::setup::preparation_probe::ProfileSample {
                native_boot: snapshot.boot,
                sequence: snapshot.sequence,
                completed_monotonic_ms: snapshot.finished_ms,
                ttl_ms: PREPARATION_SNAPSHOT_TTL_MS,
            },
        ))
    }
    fn preparation_snapshot_at(
        &self,
        snapshot: &CompletedReport,
        expected: &Digest,
        boot: &str,
        now: u64,
    ) -> Option<WorkerCapabilities> {
        if snapshot.boot != boot
            || now.checked_sub(snapshot.finished_ms)? > PREPARATION_SNAPSHOT_TTL_MS
            || &snapshot.report.profile_fingerprint != expected
        {
            return None;
        }
        // Fixed 15 tools x at most 64 search directories; paths are component-bounded
        // before metadata. No content/tree traversal or subprocess is performed.
        crate::setup::preparation_probe::bounded_path(self.shell()).ok()?;
        for dir in &self.definition.path {
            crate::setup::preparation_probe::bounded_path(dir).ok()?;
            for tool in TOOLS
                .iter()
                .copied()
                .chain(["xcrun"])
                .filter(|tool| crate::workspace::embedded::version(tool).is_none())
            {
                let binary = if tool == "xcode" { "xcodebuild" } else { tool };
                crate::setup::preparation_probe::bounded_path(&dir.join(binary)).ok()?;
            }
        }
        (snapshot.files == self.executable_identity()).then(|| snapshot.report.clone())
    }
    /// Whether `report` differs from the baseline this profile fixed at its
    /// start: a tool changed on the machine, as opposed to a worker whose
    /// configured fingerprint was never the measured one.
    pub(crate) fn drifted_from_baseline(&self, report: &WorkerCapabilities) -> bool {
        let Ok(retained) = self.report_identity.lock() else {
            return false;
        };
        retained
            .as_ref()
            .is_some_and(|initial| report.profile_fingerprint != initial.fingerprint)
    }
    /// Safe classification of an already rejected report; no new probe or private value.
    pub(crate) fn identity_failure_message(&self, report: &WorkerCapabilities) -> &'static str {
        let Ok(retained) = self.report_identity.lock() else {
            return super::identity_failure::UNAVAILABLE;
        };
        let Some(initial) = retained.as_ref() else {
            return super::identity_failure::UNAVAILABLE;
        };
        if report.profile_fingerprint == initial.fingerprint {
            return super::identity_failure::FINGERPRINT_MISMATCH;
        }
        if report.tools.iter().any(|(tool, observation)| {
            matches!(observation, ToolObservation::Available { .. })
                && !matches!(
                    initial.tools.get(tool),
                    Some(ToolObservation::Available { .. })
                )
        }) {
            return super::identity_failure::GAINED_OBSERVATION;
        }
        if report.tools.iter().any(|(tool, observation)| {
            matches!(observation, ToolObservation::Available { .. })
                && initial.tools.get(tool) != Some(observation)
        }) {
            return super::identity_failure::CHANGED_OBSERVATION;
        }
        super::identity_failure::CONTEXT_CHANGED
    }
    /// Resolve the same PATH candidates as the probes without executing them.
    /// ctime/mode catch replacement or permission changes even if mtime is kept.
    fn executable_identity(&self) -> Digest {
        type FileIdentity = (PathBuf, u64, u64, i64, i64, i64, i64, u32);
        fn identity(path: &Path) -> Option<FileIdentity> {
            let real = fs::canonicalize(path).ok()?;
            let m = fs::metadata(&real).ok()?;
            Some((
                real,
                m.ino(),
                m.len(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec(),
                m.mode(),
            ))
        }
        let tools: BTreeMap<_, _> = TOOLS
            .iter()
            .copied()
            .chain(["xcrun"])
            .filter(|tool| crate::workspace::embedded::version(tool).is_none())
            .map(|tool| {
                let binary = if tool == "xcode" { "xcodebuild" } else { tool };
                let file = self
                    .definition
                    .path
                    .iter()
                    .map(|p| p.join(binary))
                    .find(|p| executable(p))
                    .and_then(|p| identity(&p));
                (tool, file)
            })
            .collect();
        Digest::of_bytes(
            &serde_json::to_vec(&(identity(self.shell()), tools))
                .expect("executable identity serializes"),
        )
    }
    /// The rustup home this profile's tools would use: `RUSTUP_HOME`, else
    /// `~/.rustup` of the profile's `HOME`.
    /// `<CARGO_HOME>/bin` of the profile (default `~/.cargo/bin`).
    fn cargo_home_bin(&self) -> Option<PathBuf> {
        let env = self.host_environment();
        let home = match env.get("CARGO_HOME") {
            Some(home) => PathBuf::from(home),
            None => PathBuf::from(env.get("HOME")?).join(".cargo"),
        };
        home.is_absolute().then(|| home.join("bin"))
    }
    /// The `cargo-*` executables of [`Self::cargo_home_bin`] when that
    /// directory is not on the profile PATH, with their file identity. Read
    /// only: a listing and metadata, nothing runs or is written.
    fn cargo_home_tools(&self) -> Vec<(String, CargoHomeStamp)> {
        if let Ok(mut slot) = self.unreadable_path.lock() {
            slot.clear();
        }
        let Some(bin) = self.cargo_home_bin() else {
            return Vec::new();
        };
        if self.definition.path.iter().any(|p| p == &bin) {
            return Vec::new();
        }
        let listed = path_tools(std::slice::from_ref(&bin));
        if let Ok(mut slot) = self.unreadable_path.lock() {
            slot.extend(listed.unreadable);
        }
        listed
            .names
            .into_iter()
            .filter(|name| name.starts_with("cargo-"))
            .filter_map(|name| {
                let path = fs::canonicalize(bin.join(&name)).ok()?;
                let m = fs::metadata(&path).ok()?;
                Some((name, (path, m.ino(), m.len(), m.mtime(), m.mtime_nsec())))
            })
            .collect()
    }
    fn rustup_home(&self) -> Option<PathBuf> {
        let env = self.host_environment();
        let home = match env.get("RUSTUP_HOME") {
            Some(home) => PathBuf::from(home),
            None => PathBuf::from(env.get("HOME")?).join(".rustup"),
        };
        home.is_absolute().then_some(home)
    }
    /// The toolchains the user's rustup already has for this host, read
    /// only (spec 22.1): a directory listing of `<RUSTUP_HOME>/toolchains`,
    /// then each candidate's own `bin/rustc -V` and `bin/cargo -V` with a
    /// bounded probe. Nothing runs rustup, installs or writes. At most
    /// [`MAX_DETECTED_RUSTUP`] candidates are probed. After the first report
    /// only the toolchains it found are looked at again, and a toolchain
    /// whose files did not change is not probed again.
    fn detect_rustup(&self, call: Duration) -> Vec<DetectedRustup> {
        let (Some(home), Some(host)) = (self.rustup_home(), rustup_host()) else {
            return Vec::new();
        };
        let baseline = match self.report_identity.lock() {
            Ok(retained) => retained.as_ref().map(|r| r.rustup.clone()),
            Err(_) => return Vec::new(),
        };
        let candidates: Vec<(String, PathBuf)> = match baseline {
            Some(baseline) => baseline
                .into_iter()
                .map(|r| {
                    let dir = home.join("toolchains").join(&r.name);
                    (r.name, dir)
                })
                .collect(),
            None => rustup_candidates(&home.join("toolchains"), &host),
        };
        let started = Instant::now();
        let mut found = Vec::new();
        for (name, dir) in candidates.into_iter().take(MAX_DETECTED_RUSTUP) {
            let bin = dir.join("bin");
            let files = rustup_files(&bin);
            if files.is_none() {
                continue;
            }
            let seen = self.rustup_seen.lock().ok().and_then(|seen| {
                seen.get(&name)
                    .filter(|(at, _)| Some(at) == files.as_ref())
                    .map(|(_, detected)| detected.clone())
            });
            if let Some(detected) = seen {
                found.push(detected);
                continue;
            }
            // Every probe of the detection shares one bound.
            let deadline = || {
                RUSTUP_DETECTION_TOTAL
                    .saturating_sub(started.elapsed())
                    .min(call)
            };
            if deadline().is_zero() {
                break;
            }
            let mut env = self.host_environment();
            env.insert("RUSTUP_TOOLCHAIN".into(), name.clone());
            let Some(detected) = probe_rustup(&name, &bin, &env, &deadline) else {
                continue;
            };
            // The files must be the ones that answered.
            if rustup_files(&bin) != files {
                continue;
            }
            if let (Ok(mut seen), Some(files)) = (self.rustup_seen.lock(), files) {
                seen.insert(name, (files, detected.clone()));
            }
            found.push(detected);
        }
        found.sort();
        found
    }
    /// The tool versions the user's version managers already have, read
    /// only (spec 22.1): directory listings of mise, nodenv, nvm and
    /// Homebrew, then each candidate's own executable with a bounded probe.
    /// Nothing runs a manager, installs or writes. Same bounds as
    /// [`Self::detect_rustup`]: at most [`super::capability::MAX_DETECTED_INSTALLS`]
    /// candidates, one shared deadline, only the first report's installs are
    /// looked at again, and unchanged files are not probed again.
    fn detect_installs(&self, call: Duration) -> Vec<DetectedInstall> {
        let env = self.host_environment();
        let baseline = match self.report_identity.lock() {
            Ok(retained) => retained.as_ref().map(|r| r.installs.clone()),
            Err(_) => return Vec::new(),
        };
        let candidates: Vec<super::installs::Candidate> = match baseline {
            Some(baseline) => baseline
                .into_iter()
                .filter_map(|d| {
                    let (tool, exe, arg) = super::capability::DETECTED_TOOLS
                        .iter()
                        .find(|(t, _, _)| *t == d.tool)?;
                    let source = super::capability::DETECTED_SOURCES
                        .iter()
                        .find(|s| **s == d.source)?;
                    Some(super::installs::Candidate {
                        tool,
                        exe,
                        arg,
                        source,
                        bin: d.bin,
                    })
                })
                .collect(),
            None => super::installs::candidates(&env),
        };
        let started = Instant::now();
        let mut found = Vec::new();
        for c in candidates
            .into_iter()
            .take(super::capability::MAX_DETECTED_INSTALLS)
        {
            let exe = c.bin.join(c.exe);
            let Some(stamp) = file_stamp(&exe) else {
                continue;
            };
            let key = (c.tool.to_string(), c.bin.clone());
            let seen = self.installs_seen.lock().ok().and_then(|seen| {
                seen.get(&key)
                    .filter(|(at, _)| *at == stamp)
                    .map(|(_, detected)| detected.clone())
            });
            if let Some(detected) = seen {
                found.push(detected);
                continue;
            }
            let deadline = INSTALL_DETECTION_TOTAL
                .saturating_sub(started.elapsed())
                .min(call);
            if deadline.is_zero() {
                break;
            }
            let Ok(out) = bounded_probe(&exe, &[c.arg], &env, deadline) else {
                continue;
            };
            let Some(version) = super::installs::reported_version(c.tool, &out) else {
                continue;
            };
            // The file must be the one that answered.
            if file_stamp(&exe).as_ref() != Some(&stamp) {
                continue;
            }
            let detected = DetectedInstall {
                tool: c.tool.into(),
                version: version.clone(),
                source: c.source.into(),
                bin: c.bin.clone(),
                identity: Digest::of_bytes(
                    &serde_json::to_vec(&("detected_install_v1", &stamp, &version))
                        .expect("install identity serializes"),
                ),
            };
            if let Ok(mut seen) = self.installs_seen.lock() {
                seen.insert(key, (stamp, detected.clone()));
            }
            found.push(detected);
        }
        found.sort();
        found
    }
    fn probe(&self, tool: &str) -> ToolObservation {
        self.probe_within(tool, &|| self.probe_timeout)
            .unwrap_or(ToolObservation::Unknown)
    }
    /// [`Self::probe`] of every tool of [`TOOLS`], on at most
    /// [`PROBE_PARALLELISM`] threads at a time: each call keeps its own
    /// deadline, so the wait is about the slowest few calls rather than the
    /// sum of them all. The answer does not depend on the order the calls
    /// end in.
    fn probe_all(&self) -> BTreeMap<String, ToolObservation> {
        let next = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            let callers: Vec<_> = (0..PROBE_PARALLELISM.min(TOOLS.len()))
                .map(|_| {
                    scope.spawn(|| {
                        let mut probed = Vec::new();
                        while let Some(tool) =
                            TOOLS.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
                        {
                            probed.push((tool.to_string(), self.probe(tool)));
                        }
                        probed
                    })
                })
                .collect();
            callers
                .into_iter()
                .flat_map(|caller| {
                    caller
                        .join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                })
                .collect()
        })
    }
    /// Every tool is called once, then only the ones that timed out are
    /// called again, pass by pass: a tool that never answers cannot use up
    /// the repeats of the others. Every other answer is final at once.
    fn startup_probes_noting<'a>(
        &self,
        tools: impl Iterator<Item = &'a str>,
        limits: StartupProbes,
        noted: &mut Vec<String>,
    ) -> BTreeMap<String, ToolObservation> {
        let clock = StartupClock::start(limits);
        let mut observed = BTreeMap::new();
        let mut timed_out = Vec::new();
        let first: Vec<&str> = tools.collect();
        let first = self.probe_side_by_side(&first, &|| true, &|| clock.call_deadline());
        for (tool, answer) in first {
            match answer {
                Some(answer) => {
                    observed.insert(tool.to_string(), answer);
                }
                None => timed_out.push(tool),
            }
        }
        for _ in 1..limits.attempts {
            let mut still = Vec::new();
            // A repeat that would start after the shared time is not made.
            let answers =
                self.probe_side_by_side(&timed_out, &|| !clock.remaining().is_zero(), &|| {
                    clock.repeat_deadline()
                });
            for (tool, answer) in answers {
                match answer {
                    Some(answer) => {
                        observed.insert(tool.to_string(), answer);
                    }
                    None => still.push(tool),
                }
            }
            timed_out = still;
        }
        for tool in timed_out {
            noted.push(tool.to_string());
            observed.insert(tool.to_string(), ToolObservation::Unknown);
        }
        observed
    }
    /// [`Self::probe_within`] of each of `tools`, [`PROBE_PARALLELISM`] at
    /// a time, in the order of `tools`; one that `start` refuses when its
    /// turn comes is not made and timed out. Each call takes its deadline when it
    /// starts, from the shared clock, as one after the other did: calls side
    /// by side only end sooner.
    fn probe_side_by_side<'a>(
        &self,
        tools: &[&'a str],
        start: &(dyn Fn() -> bool + Sync),
        deadline: &(dyn Fn() -> Duration + Sync),
    ) -> Vec<(&'a str, Option<ToolObservation>)> {
        let next = std::sync::atomic::AtomicUsize::new(0);
        let mut answers: Vec<(usize, Option<ToolObservation>)> = std::thread::scope(|scope| {
            let callers: Vec<_> = (0..PROBE_PARALLELISM.min(tools.len()))
                .map(|_| {
                    scope.spawn(|| {
                        let mut probed = Vec::new();
                        loop {
                            let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            let Some(tool) = tools.get(i) else {
                                return probed;
                            };
                            let answer = match start() {
                                true => self.probe_within(tool, &|| deadline()),
                                false => None,
                            };
                            probed.push((i, answer));
                        }
                    })
                })
                .collect();
            callers
                .into_iter()
                .flat_map(|caller| {
                    caller
                        .join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                })
                .collect()
        });
        answers.sort_by_key(|(i, _)| *i);
        answers
            .into_iter()
            .map(|(i, answer)| (tools[i], answer))
            .collect()
    }
    /// `None`: a fixed call ran out of time, which says nothing about the tool.
    fn probe_within(&self, tool: &str, deadline: &dyn Fn() -> Duration) -> Option<ToolObservation> {
        Some(match self.probe_once(tool, deadline) {
            Ok(observed) => observed,
            Err(ProbeMiss::Failed) => ToolObservation::Unknown,
            Err(ProbeMiss::TimedOut) => return None,
        })
    }
    /// The file a probe of `tool` calls: the first executable on the profile PATH.
    fn tool_path(&self, tool: &str) -> Option<PathBuf> {
        let binary = if tool == "xcode" { "xcodebuild" } else { tool };
        self.definition
            .path
            .iter()
            .map(|p| p.join(binary))
            .find(|p| executable(p))
    }
    /// The version `path` reports for `tool` under the fixed probe; `None`:
    /// it answered no version.
    fn measure(
        &self,
        tool: &str,
        path: &Path,
        deadline: &dyn Fn() -> Duration,
    ) -> Result<Option<String>, ProbeMiss> {
        let args: &[&str] = match tool {
            "docker" => &["info", "--format", "{{.ServerVersion}}"],
            "xcode" => &["-version"],
            _ => &["--version"],
        };
        let version = bounded_probe(path, args, &self.host_environment(), deadline())?;
        let measured = measured_version(tool, &version);
        #[cfg(test)]
        if measured.is_none() {
            tests::note_miss(format!(
                "no version in {}",
                outputs(version.as_bytes(), b"")
            ));
        }
        Ok(measured)
    }
    fn probe_once(
        &self,
        tool: &str,
        deadline: &dyn Fn() -> Duration,
    ) -> Result<ToolObservation, ProbeMiss> {
        if let Some(version) = crate::workspace::embedded::version(tool) {
            return Ok(ToolObservation::Available {
                version: version.into(),
                identity: Digest::of_bytes(format!("{tool}/{version}").as_bytes()),
            });
        }
        let Some(path) = self.tool_path(tool) else {
            return Ok(ToolObservation::Unavailable);
        };
        // The standard Flutter launcher bootstraps SDK/cache even for
        // --version, and Flutter's dart launcher behaves the same: neither is
        // ever run. Flutter is measured by the version stamp of its checkout,
        // and a dart launcher by the SDK cache it would run, each only when it
        // is current; native Dart is measured by its fixed probe.
        let mut path = path;
        let mut measured = None;
        if tool == "flutter" {
            let Some((stamp, version)) = flutter_framework(&path, deadline)? else {
                return Ok(ToolObservation::Unknown);
            };
            path = stamp;
            measured = Some(version);
        }
        if tool == "dart" && !native(read_magic(&path, deadline())?) {
            let Some((sdk, version)) = flutter_dart(&path, deadline)? else {
                return Ok(ToolObservation::Unknown);
            };
            path = sdk;
            measured = Some(version);
        }
        let version = match measured {
            Some(version) => version,
            None => match self.measure(tool, &path, deadline)? {
                Some(version) => version,
                None => return Ok(ToolObservation::Unknown),
            },
        };
        let sdk_identity = if tool == "xcode" {
            let Some(xcrun) = self
                .definition
                .path
                .iter()
                .map(|p| p.join("xcrun"))
                .find(|p| executable(p))
            else {
                return Ok(ToolObservation::Unknown);
            };
            let sdk = bounded_probe(
                &xcrun,
                &["--show-sdk-path"],
                &self.host_environment(),
                deadline(),
            )?;
            let sdk = PathBuf::from(sdk.trim());
            if !sdk.is_absolute() || !sdk.is_dir() {
                return Ok(ToolObservation::Unknown);
            }
            let Ok(real_sdk) = fs::canonicalize(&sdk) else {
                return Ok(ToolObservation::Unknown);
            };
            Some(Digest::of_bytes(real_sdk.as_os_str().as_encoded_bytes()))
        } else {
            None
        };
        let Ok(real) = fs::canonicalize(&path) else {
            return Ok(ToolObservation::Unknown);
        };
        let Ok(meta) = fs::metadata(&real) else {
            return Ok(ToolObservation::Unknown);
        };
        let bytes = serde_json::to_vec(&(
            &real,
            &sdk_identity,
            meta.ino(),
            meta.len(),
            meta.mtime(),
            meta.mtime_nsec(),
            &version,
        ))
        .expect("tool identity serializes");
        Ok(ToolObservation::Available {
            version,
            identity: Digest::of_bytes(&bytes),
        })
    }
}
/// The whole time one detection of rustup toolchains may take (spec 22.1).
const RUSTUP_DETECTION_TOTAL: Duration = Duration::from_secs(8);
/// The whole time one detection of other installed tools may take.
const INSTALL_DETECTION_TOTAL: Duration = Duration::from_secs(8);
/// Entries of the toolchains directory read at most.
const MAX_RUSTUP_ENTRIES: usize = 1024;
/// What each detected install answered, by tool and bin directory.
type InstallsSeen = BTreeMap<(String, PathBuf), (FileStamp, DetectedInstall)>;
/// File identities of a toolchain's `rustc` and `cargo`.
type RustupFiles = (FileStamp, FileStamp);
/// No `st_dev`: it is assigned again at each boot and these are persisted.
type FileStamp = (PathBuf, u64, u64, i64, i64, i64, i64, u32);
fn file_stamp(path: &Path) -> Option<FileStamp> {
    let real = fs::canonicalize(path).ok()?;
    let m = fs::metadata(&real).ok()?;
    (m.is_file() && m.mode() & 0o111 != 0).then(|| {
        (
            real,
            m.ino(),
            m.len(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
            m.mode(),
        )
    })
}
fn rustup_files(bin: &Path) -> Option<RustupFiles> {
    Some((
        file_stamp(&bin.join("rustc"))?,
        file_stamp(&bin.join("cargo"))?,
    ))
}
/// The rustup host triple of this machine, when belt knows it.
pub fn rustup_host() -> Option<String> {
    let arch = match std::env::consts::ARCH {
        "aarch64" => "aarch64",
        "x86_64" => "x86_64",
        _ => return None,
    };
    let rest = match std::env::consts::OS {
        "macos" => "apple-darwin",
        "linux" => "unknown-linux-gnu",
        _ => return None,
    };
    Some(format!("{arch}-{rest}"))
}
/// The toolchain directories of `toolchains` for `host`, in the order they
/// are probed: `stable` first (a `stable` request resolves to it, so the
/// bounds never leave it out), then names that start with a version, highest
/// first, then the other channels by name. A link, a file, a name that is not UTF-8 or
/// that is for another host is skipped.
fn rustup_candidates(toolchains: &Path, host: &str) -> Vec<(String, PathBuf)> {
    let Ok(entries) = fs::read_dir(toolchains) else {
        return Vec::new();
    };
    let suffix = format!("-{host}");
    let mut found: Vec<Candidate> = Vec::new();
    for entry in entries.take(MAX_RUSTUP_ENTRIES).flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let Some(channel) = name.strip_suffix(&suffix) else {
            continue;
        };
        let path = entry.path();
        if !fs::symlink_metadata(&path).is_ok_and(|m| m.is_dir()) {
            continue;
        }
        let version = match channel.split('.').count() {
            2 => node_semver::Version::parse(format!("{channel}.0")).ok(),
            _ => node_semver::Version::parse(channel).ok(),
        };
        found.push((version, name, path));
    }
    let stable = format!("stable{suffix}");
    found.sort_by(|a, b| {
        (b.1 == stable)
            .cmp(&(a.1 == stable))
            .then_with(|| by_version(a, b))
    });
    found
        .into_iter()
        .take(MAX_DETECTED_RUSTUP)
        .map(|(_, name, path)| (name, path))
        .collect()
}
type Candidate = (Option<node_semver::Version>, String, PathBuf);
fn by_version(a: &Candidate, b: &Candidate) -> std::cmp::Ordering {
    match (&a.0, &b.0) {
        (Some(x), Some(y)) => y.cmp(x).then(a.1.cmp(&b.1)),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => a.1.cmp(&b.1),
    }
}
/// What the toolchain in `bin` reports of itself: `rustc -V` and `cargo -V`
/// must both answer, with the same version.
fn probe_rustup(
    name: &str,
    bin: &Path,
    env: &BTreeMap<String, String>,
    deadline: &dyn Fn() -> Duration,
) -> Option<DetectedRustup> {
    let answer = |tool: &str| {
        let path = bin.join(tool);
        let out = bounded_probe(&path, &["-V"], env, deadline()).ok()?;
        let version = measured_version(tool, &out)?;
        let real = fs::canonicalize(&path).ok()?;
        let m = fs::metadata(&real).ok()?;
        let identity = Digest::of_bytes(
            &serde_json::to_vec(&(
                &real,
                None::<Digest>,
                m.ino(),
                m.len(),
                m.mtime(),
                m.mtime_nsec(),
                &version,
            ))
            .expect("tool identity serializes"),
        );
        Some((version, identity))
    };
    let (version, rustc) = answer("rustc")?;
    let (cargo_version, cargo) = answer("cargo")?;
    (version == cargo_version).then(|| DetectedRustup {
        name: name.into(),
        version,
        bin: bin.to_path_buf(),
        rustc,
        cargo,
        components: rustup_components(bin, rustup_host().as_deref()),
    })
}
/// The components of the toolchain whose `bin` is `bin`, read from the
/// `lib/rustlib/components` file rustup keeps beside it (at most 64 KiB and
/// 64 names; spec 22.1). Read-only: an unreadable file is no component.
pub(crate) fn rustup_components(bin: &Path, host: Option<&str>) -> Vec<String> {
    use std::io::Read;
    let Some(dir) = bin.parent() else {
        return Vec::new();
    };
    let mut text = String::new();
    let read = fs::File::open(dir.join("lib/rustlib/components"))
        .and_then(|f| f.take(64 * 1024).read_to_string(&mut text));
    if read.is_err() {
        return Vec::new();
    }
    let mut names: Vec<String> = text
        .lines()
        .map(|line| super::capability::component_name(line, host))
        .filter(|name| super::capability::valid_name(name))
        .collect();
    names.sort();
    names.dedup();
    names.truncate(64);
    names
}
/// A file's canonical path, inode, size and mtime.
type CargoHomeStamp = (PathBuf, u64, u64, i64, i64);
/// What [`path_tools`] found: the tool names, and the directories that did
/// not answer within the deadline (they are left out, as if empty).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PathTools {
    pub(crate) names: Vec<String>,
    pub(crate) unreadable: Vec<PathBuf>,
}
/// The `cargo-*` and [`super::capability::PATH_TOOL_NAMES`] executables in
/// the directories of `path`, sorted, at most
/// [`super::capability::MAX_PATH_TOOLS`] (spec 22.1). Only directory
/// listings and metadata: nothing runs. Listing a directory can block
/// without end (a macOS privacy prompt for ~/Documents opened by a
/// LaunchAgent), so the whole listing is bounded by [`STARTUP_PROBES`]'s
/// call deadline; a directory that has not answered by then is unreadable.
pub(crate) fn path_tools(path: &[PathBuf]) -> PathTools {
    path_tools_with(path, STARTUP_PROBES.call, list_path_dir)
}
/// The path tool names in `dir`, or `None` when it cannot be listed.
fn list_path_dir(dir: &Path) -> Option<Vec<String>> {
    use std::os::unix::fs::PermissionsExt;
    let entries = fs::read_dir(dir).ok()?;
    let mut names = Vec::new();
    for entry in entries.flatten().take(4096) {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if !super::capability::path_tool_name(&name) {
            continue;
        }
        // A link is followed: `~/.cargo/bin` entries may be links.
        let executable = fs::metadata(entry.path())
            .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0);
        if executable {
            names.push(name);
        }
    }
    Some(names)
}
/// [`path_tools`] with the directory reader `read` and the whole wait
/// `limit`. Every directory is read on its own thread, all at once, and
/// waited for against one shared deadline. A read that has not returned
/// cannot be cancelled: its thread stays, and a later call for the same
/// directory waits for that thread instead of starting another (at most one
/// reader per directory, as [`read_magic`]).
fn path_tools_with<R>(path: &[PathBuf], limit: Duration, read: R) -> PathTools
where
    R: Fn(&Path) -> Option<Vec<String>> + Send + Sync + Clone + 'static,
{
    type Answer = Option<Option<Vec<String>>>;
    type Slot = std::sync::Arc<(std::sync::Mutex<Answer>, std::sync::Condvar)>;
    static IN_FLIGHT: std::sync::Mutex<BTreeMap<PathBuf, Slot>> =
        std::sync::Mutex::new(BTreeMap::new());
    fn in_flight() -> std::sync::MutexGuard<'static, BTreeMap<PathBuf, Slot>> {
        IN_FLIGHT.lock().unwrap_or_else(|e| e.into_inner())
    }
    let started = Instant::now();
    let mut dirs: Vec<&PathBuf> = Vec::new();
    for dir in path.iter().take(64) {
        if !dirs.contains(&dir) {
            dirs.push(dir);
        }
    }
    let slots: Vec<(&PathBuf, Option<Slot>)> = dirs
        .into_iter()
        .map(|dir| {
            let (slot, start) = {
                let mut readers = in_flight();
                match readers.get(dir) {
                    Some(slot) => (slot.clone(), false),
                    None => {
                        let slot = Slot::default();
                        readers.insert(dir.clone(), slot.clone());
                        (slot, true)
                    }
                }
            };
            if start {
                #[cfg(test)]
                tests::note_reader_spawned(dir);
                let reader = dir.clone();
                let answer = slot.clone();
                let read = read.clone();
                let spawned = std::thread::Builder::new()
                    .name("belt-path-read".into())
                    .spawn(move || {
                        let names = read(&reader);
                        in_flight().remove(&reader);
                        let (value, ready) = &*answer;
                        *value.lock().unwrap_or_else(|e| e.into_inner()) = Some(names);
                        ready.notify_all();
                    });
                if spawned.is_err() {
                    in_flight().remove(dir);
                    return (dir, None);
                }
            }
            (dir, Some(slot))
        })
        .collect();
    let mut found = std::collections::BTreeSet::new();
    let mut unreadable = Vec::new();
    for (dir, slot) in slots {
        let answer = slot.and_then(|slot| {
            let (value, ready) = &*slot;
            let value = value.lock().unwrap_or_else(|e| e.into_inner());
            let wait = limit.saturating_sub(started.elapsed());
            let (value, _) = ready
                .wait_timeout_while(value, wait, |v| v.is_none())
                .unwrap_or_else(|e| e.into_inner());
            value.clone()
        });
        match answer {
            Some(names) => found.extend(names.into_iter().flatten()),
            None => unreadable.push(dir.clone()),
        }
    }
    PathTools {
        names: found
            .into_iter()
            .take(super::capability::MAX_PATH_TOOLS)
            .collect(),
        unreadable,
    }
}
fn measured_version(tool: &str, output: &str) -> Option<String> {
    let text = output.trim();
    let text = match tool {
        "node" => text.strip_prefix('v')?,
        "git" => text.strip_prefix("git version ")?,
        "rustc" => text.strip_prefix("rustc ")?,
        "cargo" => text.strip_prefix("cargo ")?,
        "flutter" => text.strip_prefix("Flutter ")?,
        "dart" => text.strip_prefix("Dart SDK version: ")?,
        "xcode" => text.strip_prefix("Xcode ")?,
        _ => text,
    };
    let token = text.split_whitespace().next()?;
    let base = token.split(['-', '+']).next()?;
    if !valid_version(token)
        || !base.contains('.')
        || !base
            .split('.')
            .all(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    Some(if tool == "node" {
        format!("v{token}")
    } else {
        token.into()
    })
}
/// The first four bytes of `path`, bounded by `limit`. Opening a file can
/// block without end (a FIFO, or a macOS privacy prompt for a file under
/// ~/Documents opened by a LaunchAgent), so the read runs on its own thread
/// and a read that does not finish in time is a timed-out probe.
///
/// A blocked open cannot be cancelled, so its thread stays until the open
/// returns. Bound: at most one reader per path at a time. A probe of a path
/// whose read is still in flight starts no thread: it waits for that same
/// reader, up to its own `limit`. Repeated probes (startup repeats, drift
/// probes) therefore never pile up stuck threads: there are at most as many
/// as distinct probed paths, and a slow open that does return still answers
/// a later repeat.
fn read_magic(path: &Path, limit: Duration) -> Result<Option<[u8; 4]>, ProbeMiss> {
    wait_magic(&magic_reader(path)?, limit)
}

/// At most the first `max` bytes of `path`, read as [`read_magic`] reads (on
/// its own thread, at most one reader per path and bound at a time, waited
/// for up to `limit`). `None`: it could not be read.
fn read_head(path: &Path, max: u64, limit: Duration) -> Result<Option<Vec<u8>>, ProbeMiss> {
    wait_head(&head_reader(path, max)?, limit)
}

type HeadAnswer = Option<Option<Vec<u8>>>;
type MagicSlot = std::sync::Arc<(std::sync::Mutex<HeadAnswer>, std::sync::Condvar)>;

fn magic_reader(path: &Path) -> Result<MagicSlot, ProbeMiss> {
    head_reader(path, 4)
}

fn head_reader(path: &Path, max: u64) -> Result<MagicSlot, ProbeMiss> {
    type Key = (PathBuf, u64);
    static IN_FLIGHT: std::sync::Mutex<BTreeMap<Key, MagicSlot>> =
        std::sync::Mutex::new(BTreeMap::new());
    fn in_flight() -> std::sync::MutexGuard<'static, BTreeMap<Key, MagicSlot>> {
        IN_FLIGHT.lock().unwrap_or_else(|e| e.into_inner())
    }
    let key = (path.to_path_buf(), max);
    let (slot, start) = {
        let mut readers = in_flight();
        match readers.get(&key) {
            Some(slot) => (slot.clone(), false),
            None => {
                let slot = MagicSlot::default();
                readers.insert(key.clone(), slot.clone());
                (slot, true)
            }
        }
    };
    if start {
        #[cfg(test)]
        tests::note_reader_spawned(&key.0);
        let reader = key.clone();
        let answer = slot.clone();
        let spawned = std::thread::Builder::new()
            .name("belt-probe-read".into())
            .spawn(move || {
                // `take` ends the read once `max` bytes arrived, so a writer
                // that keeps a FIFO open does not hold the reader.
                let mut bytes = Vec::new();
                let read = std::fs::File::open(&reader.0)
                    .and_then(|f| f.take(reader.1).read_to_end(&mut bytes));
                in_flight().remove(&reader);
                let (value, ready) = &*answer;
                *value.lock().unwrap_or_else(|e| e.into_inner()) = Some(read.ok().map(|_| bytes));
                ready.notify_all();
            });
        if spawned.is_err() {
            in_flight().remove(&key);
            return Err(ProbeMiss::Failed);
        }
    }
    Ok(slot)
}

fn wait_magic(slot: &MagicSlot, limit: Duration) -> Result<Option<[u8; 4]>, ProbeMiss> {
    Ok(wait_head(slot, limit)?.and_then(|bytes| bytes.try_into().ok()))
}

fn wait_head(slot: &MagicSlot, limit: Duration) -> Result<Option<Vec<u8>>, ProbeMiss> {
    let (value, ready) = &**slot;
    let value = value.lock().unwrap_or_else(|e| e.into_inner());
    let (value, _) = ready
        .wait_timeout_while(value, limit, |v| v.is_none())
        .unwrap_or_else(|e| e.into_inner());
    value.clone().ok_or(ProbeMiss::TimedOut)
}

/// The Dart SDK a Flutter `bin/dart` launcher runs, measured without running
/// the launcher (which may download and rebuild the SDK cache even for
/// `--version`): `bin/cache/dart-sdk` of the same checkout, when its
/// `bin/dart` is native and the cache was built for the checkout's engine
/// (`bin/cache/engine-dart-sdk.stamp` is `bin/internal/engine.version`).
/// The version is the SDK's own `version` file. `None`: `launcher` is not
/// such a launcher, or its cache is missing, stale or unreadable.
fn flutter_dart(
    launcher: &Path,
    deadline: &dyn Fn() -> Duration,
) -> Result<Option<(PathBuf, String)>, ProbeMiss> {
    const MAX: u64 = 256;
    let Ok(real) = fs::canonicalize(launcher) else {
        return Ok(None);
    };
    let Some(bin) = real.parent() else {
        return Ok(None);
    };
    let sdk = bin.join("cache").join("dart-sdk");
    let dart = sdk.join("bin").join("dart");
    if !executable(&dart) || !native(read_magic(&dart, deadline())?) {
        return Ok(None);
    }
    let text = |path: PathBuf| -> Result<Option<String>, ProbeMiss> {
        Ok(read_head(&path, MAX, deadline())?
            .filter(|bytes| (bytes.len() as u64) < MAX)
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty()))
    };
    let Some(engine) = text(bin.join("internal").join("engine.version"))? else {
        return Ok(None);
    };
    if text(bin.join("cache").join("engine-dart-sdk.stamp"))?.as_ref() != Some(&engine) {
        return Ok(None);
    }
    let Some(version) = text(sdk.join("version"))? else {
        return Ok(None);
    };
    Ok(measured_version("dart", &format!("Dart SDK version: {version}")).map(|v| (dart, v)))
}

/// The Flutter framework version a checkout's `bin/flutter` launcher would
/// report, read without running it (it may download and rebuild its cache
/// even for `--version`): `frameworkVersion` of the checkout's
/// `bin/cache/flutter.version.json`, only when that stamp's
/// `frameworkRevision` is the checkout's current commit (otherwise the
/// launcher would rewrite it). The commit is read from `<root>/.git` without
/// running git: HEAD, then the loose ref it names, or packed-refs when no
/// loose ref exists. The path returned for the identity is the stamp, which
/// changes when the SDK does. `None`: `launcher` is not such a launcher, or a
/// file is missing, unreadable, oversized, malformed or stale.
fn flutter_framework(
    launcher: &Path,
    deadline: &dyn Fn() -> Duration,
) -> Result<Option<(PathBuf, String)>, ProbeMiss> {
    /// The stamp is about 600 bytes.
    const MAX_STAMP: u64 = 64 * 1024;
    /// HEAD and a loose ref are one line.
    const MAX_REF: u64 = 1024;
    /// A Flutter checkout packs every release tag: a few hundred KiB.
    const MAX_PACKED: u64 = 8 * 1024 * 1024;
    let Ok(real) = fs::canonicalize(launcher) else {
        return Ok(None);
    };
    let Some(bin) = real
        .parent()
        .filter(|b| b.file_name() == Some("bin".as_ref()))
    else {
        return Ok(None);
    };
    let Some(root) = bin.parent() else {
        return Ok(None);
    };
    let read = |path: &Path, max: u64| -> Result<Option<String>, ProbeMiss> {
        Ok(read_head(path, max, deadline())?
            .filter(|bytes| (bytes.len() as u64) < max)
            .and_then(|bytes| String::from_utf8(bytes).ok()))
    };
    let stamp = bin.join("cache").join("flutter.version.json");
    let Some(json) = read(&stamp, MAX_STAMP)? else {
        return Ok(None);
    };
    let Ok(json) = serde_json::from_str::<serde_json::Value>(&json) else {
        return Ok(None);
    };
    let (Some(version), Some(revision)) = (
        json.get("frameworkVersion").and_then(|v| v.as_str()),
        json.get("frameworkRevision").and_then(|v| v.as_str()),
    ) else {
        return Ok(None);
    };
    let git = root.join(".git");
    // A linked worktree's `.git` file is not followed: it stays unknown.
    if !fs::metadata(&git).is_ok_and(|m| m.is_dir()) {
        return Ok(None);
    }
    let Some(head) = read(&git.join("HEAD"), MAX_REF)? else {
        return Ok(None);
    };
    let commit = match head.trim_end().strip_prefix("ref: ") {
        None => head.trim_end().to_string(),
        Some(name) => {
            let name = name.trim();
            if !name.starts_with("refs/")
                || name
                    .split('/')
                    .any(|part| part.is_empty() || part == "." || part == "..")
            {
                return Ok(None);
            }
            let loose = git.join(name);
            if fs::symlink_metadata(&loose).is_ok() {
                // A loose ref takes precedence over packed-refs.
                let Some(text) = read(&loose, MAX_REF)? else {
                    return Ok(None);
                };
                text.trim_end().to_string()
            } else {
                let Some(packed) = read(&git.join("packed-refs"), MAX_PACKED)? else {
                    return Ok(None);
                };
                let Some(sha) = packed.lines().find_map(|line| {
                    if line.starts_with('#') || line.starts_with('^') {
                        return None;
                    }
                    let (sha, r) = line.split_once(' ')?;
                    (r == name).then_some(sha)
                }) else {
                    return Ok(None);
                };
                sha.to_string()
            }
        }
    };
    let full_sha = matches!(commit.len(), 40 | 64)
        && commit
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    if !full_sha || commit != revision {
        return Ok(None);
    }
    Ok(measured_version("flutter", &format!("Flutter {version}")).map(|v| (stamp, v)))
}

/// Whether `magic` starts a native executable (ELF or Mach-O).
fn native(magic: Option<[u8; 4]>) -> bool {
    matches!(
        magic,
        Some(
            [0x7f, b'E', b'L', b'F']
                | [0xcf, 0xfa, 0xed, 0xfe]
                | [0xfe, 0xed, 0xfa, 0xcf]
                | [0xca, 0xfe, 0xba, 0xbe]
        )
    )
}

fn executable(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

/// Nonblocking pipe reads bound output and avoid waiting on descendant-held
/// pipes. WNOWAIT retains the leader pid until group cleanup and reap.
fn bounded_probe(
    path: &Path,
    args: &[&str],
    env: &BTreeMap<String, String>,
    deadline: Duration,
) -> Result<String, ProbeMiss> {
    static SWEPT: std::sync::Once = std::sync::Once::new();
    let parent = std::env::temp_dir();
    // A process that was killed, or that exited, in the middle of a probe ran
    // no destructor: its directory is removed here, once it is proven gone.
    SWEPT.call_once(|| {
        crate::platform::owned_temp::sweep(&parent, PROBE_DIR_PREFIX);
    });
    bounded_probe_in(&parent, path, args, env, deadline)
}
/// The probe runs in an empty directory under `parent`. It is removed on every
/// return below, after the probed process group is killed and its leader reaped.
fn bounded_probe_in(
    parent: &Path,
    path: &Path,
    args: &[&str],
    env: &BTreeMap<String, String>,
    deadline: Duration,
) -> Result<String, ProbeMiss> {
    let cwd = crate::platform::owned_temp::OwnedTemp::new_in(parent, PROBE_DIR_PREFIX)
        .map_err(|e| miss(ProbeMiss::Failed, || format!("probe directory: {e}")))?;
    bounded_run(cwd.path(), path, args, env, deadline, MAX_PROBE_BYTES)
}
/// A version manager's listing (spec 22.1): `program` with `argv` in `cwd`,
/// with exactly `env`, killed with its process group at `deadline`, its
/// stdout bounded to `max_bytes`. The output of a run that succeeded, or why
/// there is none.
pub(crate) fn run_listing(
    program: &Path,
    argv: &[String],
    env: &BTreeMap<String, String>,
    cwd: &Path,
    deadline: Duration,
    max_bytes: u64,
) -> Result<String, String> {
    let args: Vec<&str> = argv.iter().map(String::as_str).collect();
    bounded_run(cwd, program, &args, env, deadline, max_bytes).map_err(|e| match e {
        ProbeMiss::TimedOut => format!("no answer within {}s", deadline.as_secs()),
        _ => "it failed or printed more than allowed".to_string(),
    })
}
/// [`bounded_probe_in`] in `cwd`, with stdout and stderr each bounded to
/// `max_bytes`.
fn bounded_run(
    cwd: &Path,
    path: &Path,
    args: &[&str],
    env: &BTreeMap<String, String>,
    deadline: Duration,
    max_bytes: u64,
) -> Result<String, ProbeMiss> {
    let started = Instant::now();
    let mut child = Command::new(path)
        .args(args)
        .current_dir(cwd)
        .env_clear()
        .envs(env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .map_err(|e| miss(ProbeMiss::Failed, || format!("spawn: {e}")))?;
    let pid = child.id();
    // Every failure after spawn still passes through owned group cleanup/reap.
    let output = probe_output(&mut child, deadline, max_bytes);
    // Our unreaped Child owns pid, so this group number cannot be recycled.
    if let Ok(group) = i32::try_from(pid) {
        crate::platform::signal_process_group(group, libc::SIGKILL);
    }
    let status = child
        .wait()
        .map_err(|e| miss(ProbeMiss::Failed, || format!("wait: {e}")))?;
    // The timeout was decided before the kill above; its status is no answer.
    let (stdout, stderr) = output?;
    if !status.success() {
        return Err(miss(ProbeMiss::Failed, || {
            let at = started.elapsed();
            format!("{status:?} after {at:?}, {}", outputs(&stdout, &stderr))
        }));
    }
    let output = if stdout.is_empty() { stderr } else { stdout };
    String::from_utf8(output).map_err(|e| {
        miss(ProbeMiss::Failed, || {
            format!("not UTF-8: {}", outputs(e.as_bytes(), b""))
        })
    })
}
/// Test builds record why a probe missed, so a rare failure of a probe test
/// names its cause; other builds drop the reason unbuilt. A diagnostic aid only.
fn miss(kind: ProbeMiss, why: impl FnOnce() -> String) -> ProbeMiss {
    #[cfg(test)]
    tests::note_miss(format!("{kind:?}: {}", why()));
    #[cfg(not(test))]
    drop(why);
    kind
}
#[cfg(test)]
fn outputs(stdout: &[u8], stderr: &[u8]) -> String {
    let cut = |b: &[u8]| String::from_utf8_lossy(&b[..b.len().min(200)]).into_owned();
    format!("stdout {:?}, stderr {:?}", cut(stdout), cut(stderr))
}
#[cfg(not(test))]
fn outputs(_: &[u8], _: &[u8]) -> String {
    String::new()
}
/// Observe exit before the deadline: the parent may resume late after the
/// child has already finished. The caller retains group cleanup and reaping.
/// Returns stdout and stderr.
fn probe_output(
    child: &mut std::process::Child,
    deadline: Duration,
    max_bytes: u64,
) -> Result<(Vec<u8>, Vec<u8>), ProbeMiss> {
    let pid = child.id();
    let mut out = child.stdout.take().ok_or(ProbeMiss::Failed)?;
    let mut err = child.stderr.take().ok_or(ProbeMiss::Failed)?;
    for fd in [out.as_raw_fd(), err.as_raw_fd()] {
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
            let errno = std::io::Error::last_os_error();
            return Err(miss(ProbeMiss::Failed, || format!("fcntl: {errno}")));
        }
    }
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let started = Instant::now();
    let read_miss = |e: Option<std::io::Error>, stdout: &[u8], stderr: &[u8]| {
        miss(ProbeMiss::Failed, || {
            let e = e.map_or("more output than allowed".into(), |e| e.to_string());
            let at = started.elapsed();
            format!("read: {e} after {at:?}, {}", outputs(stdout, stderr))
        })
    };
    loop {
        if let Err(e) = read_available(&mut out, &mut stdout, max_bytes)
            .and_then(|()| read_available(&mut err, &mut stderr, max_bytes))
        {
            return Err(read_miss(e, &stdout, &stderr));
        }
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let observed = unsafe {
            libc::waitid(
                libc::P_PID,
                pid,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if observed != 0 {
            let errno = std::io::Error::last_os_error();
            return Err(miss(ProbeMiss::Failed, || {
                let at = started.elapsed();
                format!("waitid: {errno} after {at:?}")
            }));
        }
        if unsafe { info.si_pid() } == pid as i32 {
            if let Err(e) = read_available(&mut out, &mut stdout, max_bytes)
                .and_then(|()| read_available(&mut err, &mut stderr, max_bytes))
            {
                return Err(read_miss(e, &stdout, &stderr));
            }
            return Ok((stdout, stderr));
        }
        if started.elapsed() >= deadline {
            return Err(miss(ProbeMiss::TimedOut, || {
                let at = started.elapsed();
                format!("after {at:?}, {}", outputs(&stdout, &stderr))
            }));
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}
/// `Err(None)`: more output than allowed.
fn read_available(
    input: &mut impl Read,
    output: &mut Vec<u8>,
    max_bytes: u64,
) -> Result<(), Option<std::io::Error>> {
    loop {
        let mut chunk = [0u8; 1024];
        let left = (max_bytes + 1).saturating_sub(output.len() as u64) as usize;
        if left == 0 {
            return Err(None);
        }
        let length = chunk.len().min(left);
        match input.read(&mut chunk[..length]) {
            Ok(0) => return Ok(()),
            Ok(n) => {
                output.extend_from_slice(&chunk[..n]);
                if output.len() as u64 > max_bytes {
                    return Err(None);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Some(e)),
        }
    }
}

/// For a test that is not about the live deadline: its fakes are decided by
/// what they print, not by how fast a loaded host starts a new script. A fake
/// that must time out sleeps far longer than this.
#[cfg(test)]
fn patient(profile: Profile) -> Profile {
    Profile {
        probe_timeout: Duration::from_secs(2),
        ..profile
    }
}

/// Logical CPU cores of this host, when the platform says.
pub(crate) fn host_cores() -> Option<u32> {
    std::thread::available_parallelism()
        .ok()
        .and_then(|n| u32::try_from(n.get()).ok())
}

/// Physical memory of this host in bytes, read once: `sysctlbyname(hw.memsize)`
/// on macOS, `MemTotal` of `/proc/meminfo` elsewhere. None when unreadable.
pub(crate) fn host_memory_bytes() -> Option<u64> {
    static MEMORY: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    *MEMORY.get_or_init(|| {
        #[cfg(target_os = "macos")]
        {
            let mut size: u64 = 0;
            let mut len = std::mem::size_of::<u64>();
            // SAFETY: `size` and `len` are valid for the 8 bytes the kernel
            // writes for `hw.memsize`; the name is a NUL-terminated literal.
            let rc = unsafe {
                libc::sysctlbyname(
                    c"hw.memsize".as_ptr(),
                    (&raw mut size).cast(),
                    &raw mut len,
                    std::ptr::null_mut(),
                    0,
                )
            };
            (rc == 0 && size > 0).then_some(size)
        }
        #[cfg(not(target_os = "macos"))]
        {
            let text = std::fs::read_to_string("/proc/meminfo").ok()?;
            let kib: u64 = text
                .lines()
                .find_map(|l| l.strip_prefix("MemTotal:"))?
                .trim()
                .trim_end_matches("kB")
                .trim()
                .parse()
                .ok()?;
            kib.checked_mul(1024)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;
    /// How many readers [`read_magic`] started for each path.
    pub(super) static READERS_SPAWNED: std::sync::Mutex<BTreeMap<PathBuf, usize>> =
        std::sync::Mutex::new(BTreeMap::new());
    thread_local! {
        /// Why each probe on this thread missed, oldest first.
        static MISSES: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    }
    pub(super) fn note_miss(why: String) {
        MISSES.with(|m| m.borrow_mut().push(why));
    }
    /// Asserts `tool` is available; a miss names its recorded reasons.
    #[track_caller]
    fn assert_available(p: &Profile, tool: &str) {
        MISSES.with(|m| m.borrow_mut().clear());
        let observed = p.probe(tool);
        let misses = MISSES.with(|m| std::mem::take(&mut *m.borrow_mut()));
        assert!(
            matches!(observed, ToolObservation::Available { .. }),
            "{tool}: {observed:?}, misses: {misses:?}"
        );
    }
    pub(super) fn note_reader_spawned(path: &Path) {
        *READERS_SPAWNED
            .lock()
            .unwrap()
            .entry(path.to_path_buf())
            .or_default() += 1;
    }
    #[test]
    fn repeated_probes_of_a_blocking_file_start_at_most_one_reader() {
        let root = crate::test_tmp::tempdir().unwrap();
        let fifo = root.path().join("dart");
        let c = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        let spawned = || READERS_SPAWNED.lock().unwrap().get(&fifo).copied();
        for _ in 0..5 {
            assert_eq!(
                read_magic(&fifo, Duration::from_millis(50)),
                Err(ProbeMiss::TimedOut)
            );
        }
        assert_eq!(spawned(), Some(1));
        // A probe made while the read is in flight waits for that same
        // reader: a writer lets the blocked open return, and it answers.
        // The writer stays open until the reader has answered. A writer that
        // opens and closes at once can leave the woken reader blocked for
        // good on macOS when the reader thread is not scheduled in between.
        let reader = magic_reader(&fifo).unwrap();
        let mut writer = OpenOptions::new().write(true).open(&fifo).unwrap();
        std::io::Write::write_all(&mut writer, b"\x7fELF").unwrap();
        assert_eq!(
            wait_magic(&reader, Duration::from_secs(10)),
            Ok(Some(*b"\x7fELF"))
        );
        drop(writer);
        assert_eq!(spawned(), Some(1));
        // The path is free again: the next probe starts one new reader.
        let next = magic_reader(&fifo).unwrap();
        assert_eq!(
            wait_magic(&next, Duration::from_millis(50)),
            Err(ProbeMiss::TimedOut)
        );
        // Keep the second writer open until the new reader reports its bytes.
        // This also verifies that it did not return the first reader's bytes.
        let mut writer = OpenOptions::new().write(true).open(&fifo).unwrap();
        std::io::Write::write_all(&mut writer, b"dart").unwrap();
        assert_eq!(
            wait_magic(&next, Duration::from_secs(10)),
            Ok(Some(*b"dart"))
        );
        assert_eq!(spawned(), Some(2));
    }
    /// `st_dev` is assigned again at each boot, so the persisted identities
    /// are exactly these fields and the device is not one of them.
    #[test]
    fn persisted_tool_identities_do_not_hold_the_device() {
        let dir = crate::test_tmp::tempdir().unwrap();
        fake(dir.path(), "node", "printf 'v22.0.0\\n'", 0o700);
        let profile = patient(Profile::load(dir.path(), &env(dir.path())).unwrap());
        let real = fs::canonicalize(dir.path().join("node")).unwrap();
        let m = fs::metadata(&real).unwrap();
        let expected = |sdk: Option<Digest>, version: &str| {
            Digest::of_bytes(
                &serde_json::to_vec(&(
                    &real,
                    sdk,
                    m.ino(),
                    m.len(),
                    m.mtime(),
                    m.mtime_nsec(),
                    version,
                ))
                .unwrap(),
            )
        };
        assert_eq!(
            profile.probe("node"),
            ToolObservation::Available {
                version: "v22.0.0".into(),
                identity: expected(None, "v22.0.0"),
            }
        );
        assert_eq!(
            file_stamp(&real),
            Some((
                real.clone(),
                m.ino(),
                m.len(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec(),
                m.mode(),
            ))
        );
    }
    /// The file identities that go into `profile_fingerprint` are these
    /// fields: `st_dev`, assigned again at each boot, is not one of them.
    #[test]
    fn the_files_in_the_profile_fingerprint_do_not_hold_the_device() {
        let dir = crate::test_tmp::tempdir().unwrap();
        fake(dir.path(), "node", "exit 0", 0o700);
        let bin = dir.path().join(".cargo/bin");
        fs::create_dir_all(&bin).unwrap();
        fake(&bin, "cargo-x", "exit 0", 0o700);
        let profile = Profile::load(dir.path(), &env(dir.path())).unwrap();

        let identity = |path: &Path| {
            let real = fs::canonicalize(path).unwrap();
            let m = fs::metadata(&real).unwrap();
            (
                real,
                m.ino(),
                m.len(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec(),
                m.mode(),
            )
        };
        let tools: BTreeMap<_, _> = TOOLS
            .iter()
            .copied()
            .chain(["xcrun"])
            .filter(|tool| crate::workspace::embedded::version(tool).is_none())
            .map(|tool| {
                let file = (tool == "node").then(|| identity(&dir.path().join("node")));
                (tool, file)
            })
            .collect();
        assert!(tools["node"].is_some());
        assert_eq!(
            profile.executable_identity(),
            Digest::of_bytes(
                &serde_json::to_vec(&(Some(identity(profile.shell())), tools)).unwrap()
            )
        );

        let real = fs::canonicalize(bin.join("cargo-x")).unwrap();
        let m = fs::metadata(&real).unwrap();
        assert_eq!(
            profile.cargo_home_tools(),
            [(
                "cargo-x".to_string(),
                (real, m.ino(), m.len(), m.mtime(), m.mtime_nsec()),
            )]
        );
    }
    fn fake(dir: &Path, name: &str, body: &str, mode: u32) {
        let path = dir.join(name);
        fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }
    fn env(dir: &Path) -> BTreeMap<String, String> {
        [
            ("PATH".into(), dir.to_str().unwrap().into()),
            ("HOME".into(), dir.to_str().unwrap().into()),
        ]
        .into()
    }
    #[test]
    fn an_exited_probe_returns_output_after_the_deadline() {
        let mut child = Command::new("/bin/sh")
            .args(["-c", "printf 'probe answer\\n'"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // Wait for exit without reaping, so the probe observes a real exited
        // child deterministically, with no scheduling delay or sleep assumed.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let observed = unsafe {
            libc::waitid(
                libc::P_PID,
                child.id(),
                &mut info,
                libc::WEXITED | libc::WNOWAIT,
            )
        };
        let output = probe_output(&mut child, Duration::ZERO, MAX_PROBE_BYTES);
        let status = child.wait().unwrap();
        assert_eq!(observed, 0);
        assert!(status.success());
        assert_eq!(output, Ok((b"probe answer\n".to_vec(), Vec::new())));
    }

    /// Every way a probe ends removes its directory: an answer, a failing
    /// tool, a tool that cannot be started, too much output, and a timeout
    /// whose descendant keeps the directory as its working directory.
    #[test]
    fn a_probe_leaves_nothing_under_its_parent_however_it_ends() {
        let tmp = crate::test_tmp::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        let parent = tmp.path().join("probes");
        fs::create_dir(&bin).unwrap();
        fs::create_dir(&parent).unwrap();
        // The tool sees an empty directory that this process is recorded to own.
        fake(&bin, "answers", "pwd -P; ls; cat ../owner", 0o755);
        fake(&bin, "fails", "echo no; exit 3", 0o755);
        fake(&bin, "floods", "yes | head -c 20000", 0o755);
        fake(&bin, "hangs", "(sleep 30 &) ; sleep 30", 0o755);
        fake(&bin, "unreadable", "echo 1", 0o111);
        let env: BTreeMap<String, String> =
            [("PATH".to_string(), "/usr/bin:/bin".to_string())].into();
        let run = |tool: &str, limit: u64| {
            let got = bounded_probe_in(
                &parent,
                &bin.join(tool),
                &[],
                &env,
                Duration::from_millis(limit),
            );
            assert!(
                fs::read_dir(&parent).unwrap().next().is_none(),
                "{tool} left a probe directory"
            );
            got
        };
        let answer = run("answers", 10_000).unwrap();
        let mut lines = answer.lines();
        let cwd = Path::new(lines.next().unwrap());
        assert_eq!(cwd.parent().unwrap().parent().unwrap(), parent);
        let name = cwd.parent().unwrap().file_name().unwrap().to_str().unwrap();
        assert!(name.starts_with(PROBE_DIR_PREFIX), "{name}");
        assert_eq!(lines.nth(1).unwrap(), std::process::id().to_string());
        assert_eq!(run("fails", 10_000), Err(ProbeMiss::Failed));
        assert_eq!(run("floods", 10_000), Err(ProbeMiss::Failed));
        assert_eq!(run("unreadable", 10_000), Err(ProbeMiss::Failed));
        assert_eq!(run("missing", 10_000), Err(ProbeMiss::Failed));
        assert_eq!(run("hangs", 100), Err(ProbeMiss::TimedOut));
        // Opening the file itself can block (a FIFO with no writer, or a
        // privacy prompt): the read is bounded by the same deadline.
        let fifo = bin.join("blocks-on-open");
        let c = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        assert_eq!(
            read_magic(&fifo, Duration::from_millis(100)),
            Err(ProbeMiss::TimedOut)
        );
        let own = read_magic(&std::env::current_exe().unwrap(), Duration::from_secs(10)).unwrap();
        assert!(own.is_some());
        // No parent to make the directory in: a failed probe, nothing made.
        assert_eq!(
            bounded_probe_in(
                &tmp.path().join("absent"),
                &bin.join("answers"),
                &[],
                &env,
                Duration::from_secs(10),
            ),
            Err(ProbeMiss::Failed)
        );
        assert!(!tmp.path().join("absent").exists());
    }
    fn write_profile(dir: &Path, active: &str, extra: &str) {
        fs::write(dir.join("profiles.toml"), format!("schema_version = 1\nactive = {active:?}\n[profiles.node22]\npath = [{:?}]\nshell = \"/bin/sh\"\ncache_namespace = \"node22\"\n{extra}", dir.to_str().unwrap())).unwrap();
        fs::set_permissions(dir.join("profiles.toml"), fs::Permissions::from_mode(0o600)).unwrap();
    }
    /// The measured profile: a tool that gave no answer keeps its earlier
    /// `Available`; a new version or an absent tool replaces it.
    #[test]
    fn a_tool_without_an_answer_keeps_its_measured_version() {
        let dir = crate::test_tmp::tempdir().unwrap();
        fake(dir.path(), "node", "printf 'v22.0.0\\n'", 0o700);
        fake(dir.path(), "npm", "printf '10.0.0\\n'", 0o700);
        let profile = Profile::load(dir.path(), &env(dir.path())).unwrap();
        let before = profile.startup_report();
        let mut next = before.clone();
        next.tools.insert("node".into(), ToolObservation::Unknown);
        next.tools
            .insert("npm".into(), ToolObservation::Unavailable);
        let timed_out = ["node".to_string()];
        let (settled, held) = settle(Some(&before), next.clone(), &timed_out);
        assert_eq!(settled.tools["node"], before.tools["node"]);
        assert_eq!(settled.tools["npm"], ToolObservation::Unavailable);
        assert_eq!(held, ["node"]);
        // A probe that failed is an answer: unknown, not held.
        let (failed, held) = settle(Some(&before), next.clone(), &[]);
        assert_eq!(failed.tools["node"], ToolObservation::Unknown);
        assert!(held.is_empty());
        let (first, held) = settle(None, next, &timed_out);
        assert_eq!(first.tools["node"], ToolObservation::Unknown);
        assert!(held.is_empty());
    }
    /// Questions are answered from the measured profile: no probe per
    /// question while the tool files are unchanged, and a changed file is
    /// measured again.
    #[test]
    fn the_measured_profile_answers_without_a_probe_until_a_tool_changes() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let calls = dir.path().join("calls");
        let node =
            |version: &str| format!("echo x >> '{}'; printf '{version}\\n'", calls.display());
        fake(dir.path(), "node", &node("v22.0.0"), 0o700);
        let profile = Profile::load(dir.path(), &env(dir.path())).unwrap();
        profile.startup_report();
        let count = || fs::read_to_string(&calls).unwrap().lines().count();
        let measured = count();
        for _ in 0..3 {
            let (report, _) = profile.measured_profile();
            assert!(
                matches!(&report.tools["node"], ToolObservation::Available { version, .. } if version == "v22.0.0")
            );
        }
        assert_eq!(count(), measured, "a question probed node");
        fake(dir.path(), "node", &node("v23.0.0"), 0o700);
        let (report, _) = profile.measured_profile();
        assert!(
            matches!(&report.tools["node"], ToolObservation::Available { version, .. } if version == "v23.0.0")
        );
    }
    #[test]
    fn overlapping_live_reports_share_a_probe_but_the_next_report_measures_again() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let calls = dir.path().join("calls");
        let release = dir.path().join("release");
        fake(
            dir.path(),
            "node",
            &format!(
                "echo x >> '{}'; while [ ! -f '{}' ]; do /bin/sleep 0.02; done; echo v22.0.0",
                calls.display(),
                release.display()
            ),
            0o700,
        );
        let mut profile = Profile::load(dir.path(), &env(dir.path())).unwrap();
        profile.probe_timeout = Duration::from_secs(15);
        std::thread::scope(|scope| {
            let first = scope.spawn(|| profile.report());
            let second = scope.spawn(|| profile.report());
            let start = Instant::now();
            while !(calls.exists() && profile.live_report.lock().unwrap().strong_count() == 2) {
                assert!(
                    start.elapsed() < Duration::from_secs(10),
                    "reports did not overlap"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            fs::write(&release, "").unwrap();
            assert_eq!(first.join().unwrap().tools, second.join().unwrap().tools);
        });
        assert_eq!(fs::read_to_string(&calls).unwrap(), "x\n");
        profile.report();
        assert_eq!(fs::read_to_string(&calls).unwrap(), "x\nx\n");
    }
    /// A report probes its tools side by side: each of two tools answers
    /// only once the other has started (a report that called them one after
    /// the other would see the first give up), and both are measured. (Not
    /// node: the install detection beside the probes calls it too. The probe
    /// PATH is the fake directory alone, hence the absolute paths.)
    #[test]
    fn a_report_probes_its_tools_side_by_side() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let started = dir.path().join("started");
        for (tool, version) in [("npm", "10.2.0"), ("pnpm", "9.0.0")] {
            fake(
                dir.path(),
                tool,
                &format!(
                    "echo {tool} >> '{started}'; i=0; \
                     while [ \"$(/usr/bin/grep -c . '{started}')\" -lt 2 ]; do \
                       i=$((i+1)); [ $i -gt 250 ] && exit 0; /bin/sleep 0.02; \
                     done; echo {version}",
                    started = started.display()
                ),
                0o700,
            );
        }
        let mut profile = Profile::load(dir.path(), &env(dir.path())).unwrap();
        profile.probe_timeout = Duration::from_secs(15);
        let report = profile.report();
        assert!(
            matches!(&report.tools["pnpm"], ToolObservation::Available { version, .. } if version == "9.0.0"),
            "{:?}",
            report.tools["pnpm"]
        );
        assert!(
            matches!(&report.tools["npm"], ToolObservation::Available { version, .. } if version == "10.2.0"),
            "{:?}",
            report.tools["npm"]
        );
        assert_eq!(
            report.tools.keys().map(String::as_str).collect::<Vec<_>>(),
            {
                let mut tools = TOOLS.to_vec();
                tools.sort_unstable();
                tools
            },
            "every tool, each once"
        );
    }

    /// A task's acceptance checks against the measured profile: no probe
    /// while the tool files are unchanged and the profile is fresh; a
    /// changed file is measured again before the answer, so a real version
    /// change is still seen, and a profile older than the refresh bound is
    /// measured again (in the background).
    #[test]
    fn acceptance_probes_only_on_drift_or_once_the_profile_is_old() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let calls = dir.path().join("calls");
        let node =
            |version: &str| format!("echo x >> '{}'; printf '{version}\\n'", calls.display());
        fake(dir.path(), "node", &node("v22.0.0"), 0o700);
        let profile = Profile::load(dir.path(), &env(dir.path())).unwrap();
        profile.startup_report();
        let count = || fs::read_to_string(&calls).unwrap().lines().count();
        let measured = count();
        let version = |report: &WorkerCapabilities| match &report.tools["node"] {
            ToolObservation::Available { version, .. } => version.clone(),
            other => panic!("node is {other:?}"),
        };
        for _ in 0..3 {
            assert_eq!(version(&profile.accepted_profile().0), "v22.0.0");
        }
        assert_eq!(count(), measured, "an acceptance probed node");
        fake(dir.path(), "node", &node("v23.0.0"), 0o700);
        assert_eq!(version(&profile.accepted_profile().0), "v23.0.0");
        let after_drift = count();
        assert!(after_drift > measured, "a changed node was not measured");
        let old = Instant::now()
            .checked_sub(RESOLUTION_REFRESH + Duration::from_secs(1))
            .expect("the clock is past the bound");
        profile
            .resolution
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .measured = old;
        profile.accepted_profile();
        wait_for_refresh(&profile);
        assert!(
            count() > after_drift,
            "an old profile was not measured again"
        );
    }

    /// Until no background measurement runs (at most 10 s).
    fn wait_for_refresh(profile: &Profile) {
        let until = Instant::now() + Duration::from_secs(10);
        while profile.refreshing.load(Ordering::SeqCst) && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!profile.refreshing.load(Ordering::SeqCst));
    }

    fn aged(profile: &Profile, by: Duration) {
        let old = Instant::now()
            .checked_sub(by)
            .expect("the clock is past the age");
        profile
            .resolution
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .measured = old;
    }

    /// Stale-while-revalidate: a profile older than the refresh bound with
    /// unchanged tool files answers at once and is measured again in the
    /// background; only past the hard bound, or on drift, is the answer
    /// measured first. A version behind an unchanged file (a shim reading
    /// it from elsewhere) is seen by the next acceptance after that.
    #[test]
    fn an_old_profile_answers_at_once_and_is_measured_again_in_the_background() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let shim = dir.path().join("version");
        fs::write(&shim, "v22.0.0\n").unwrap();
        fake(
            dir.path(),
            "node",
            &format!("/bin/cat '{}'", shim.display()),
            0o700,
        );
        let profile = patient(Profile::load(dir.path(), &env(dir.path())).unwrap());
        profile.startup_report();
        let version = |report: &WorkerCapabilities| match &report.tools["node"] {
            ToolObservation::Available { version, .. } => version.clone(),
            other => panic!("node is {other:?}"),
        };
        let measured = profile.measurements.load(Ordering::SeqCst);
        fs::write(&shim, "v23.0.0\n").unwrap();
        // Fresh: the cache, nothing measured.
        assert_eq!(version(&profile.accepted_profile().0), "v22.0.0");
        assert!(!profile.refreshing.load(Ordering::SeqCst));
        // Past the refresh bound: still the cache at once, the measurement
        // behind it; the next acceptance sees the new version.
        aged(&profile, RESOLUTION_REFRESH + Duration::from_secs(1));
        assert_eq!(version(&profile.accepted_profile().0), "v22.0.0");
        assert_eq!(profile.measurements.load(Ordering::SeqCst), measured);
        wait_for_refresh(&profile);
        assert_eq!(version(&profile.accepted_profile().0), "v23.0.0");
        // Past the hard bound: measured before the answer.
        fs::write(&shim, "v24.0.0\n").unwrap();
        aged(&profile, RESOLUTION_MAX_AGE + Duration::from_secs(1));
        assert_eq!(version(&profile.accepted_profile().0), "v24.0.0");
        assert_eq!(profile.measurements.load(Ordering::SeqCst), measured + 1);
    }

    #[test]
    fn actual_path_versions_and_private_profile_are_authoritative() {
        let a = crate::test_tmp::tempdir().unwrap();
        let b = crate::test_tmp::tempdir().unwrap();
        fake(a.path(), "node", "printf 'v22.0.0\\n'", 0o700);
        fake(b.path(), "node", "printf 'v20.0.0\\n'", 0o700);
        let p22 = Profile::load(a.path(), &env(a.path())).unwrap();
        let p20 = Profile::load(b.path(), &env(b.path())).unwrap();
        let a_report = p22.startup_report();
        let b_report = p20.startup_report();
        assert!(
            matches!(&a_report.tools["node"], ToolObservation::Available {version,..} if version == "v22.0.0")
        );
        assert!(
            matches!(&b_report.tools["node"], ToolObservation::Available {version,..} if version == "v20.0.0")
        );
        assert_ne!(a_report.profile_fingerprint, b_report.profile_fingerprint);
        assert_eq!(
            p22.execution_environment(&[("ORDINARY_VAR".into(), "kept".into())].into())
                .unwrap()["ORDINARY_VAR"],
            "kept"
        );
        assert!(p22
            .execution_environment(&[("PATH".into(), "/different".into())].into())
            .is_err());
        assert!(p22
            .execution_environment(&[("PATH".into(), a.path().to_str().unwrap().into())].into())
            .is_ok());

        write_profile(
            a.path(),
            "node22",
            "allowed_env = [\"CONSTANT\"]\n[profiles.node22.env]\nCONSTANT = \"value\"",
        );
        let p = Profile::load(a.path(), &env(b.path())).unwrap();
        assert_eq!(p.name(), "node22");
        assert_eq!(p.environment()["PATH"], a.path().to_str().unwrap());
        assert_eq!(p.environment()["SHELL"], "/bin/sh");
        assert_eq!(p.environment()["CONSTANT"], "value");
        assert!(p
            .execution_environment(&[("UNLISTED".into(), "value".into())].into())
            .is_err());
        assert!(p
            .execution_environment(&[("CONSTANT".into(), "allowed".into())].into())
            .is_ok());
        assert!(!format!("{p:?}").contains("value"));
        let public = serde_json::to_string(&p.report()).unwrap();
        assert!(!public.contains(a.path().to_str().unwrap()));
        assert!(!public.contains("CONSTANT"));
        assert!(!public.contains("value"));
        write_profile(a.path(), "absent", "");
        assert!(Profile::load(a.path(), &env(a.path())).is_err());
    }
    #[test]
    fn transient_unknown_preserves_identity_without_claiming_availability() {
        let root = crate::test_tmp::tempdir().unwrap();
        let marker = root.path().join("probe-mode");
        fake(root.path(), "node", &format!(
            "mode=; if [ -r {marker:?} ]; then IFS= read -r mode < {marker:?} || :; fi; case \"$mode\" in timeout) /bin/sleep 30;; changed) echo v20.0.0;; *) echo v22.0.0;; esac"
        ), 0o700);
        let profile = patient(Profile::load(root.path(), &env(root.path())).unwrap());
        // Establish the known baseline through the actual resident startup
        // path. The later deliberately unknown sample still uses report().
        let initial = profile.startup_report();
        assert!(matches!(
            initial.tools["node"],
            ToolObservation::Available { .. }
        ));
        fs::write(&marker, "timeout").unwrap();
        let unknown = profile.report();
        assert_eq!(unknown.tools["node"], ToolObservation::Unknown);
        assert_eq!(unknown.profile_fingerprint, initial.profile_fingerprint);
        let required =
            super::super::capability::ExecutionRequirements::parse(None, &["node".into()]).unwrap();
        assert!(!super::super::capability::missing_with_installable(
            &required,
            Some(&unknown),
            None
        )
        .is_empty());
        fs::write(&marker, "changed").unwrap();
        let changed = profile.report();
        assert_ne!(changed.profile_fingerprint, initial.profile_fingerprint);
        assert_eq!(
            profile.identity_failure_message(&changed),
            "worker profile native observation changed"
        );
        assert!(profile.drifted_from_baseline(&changed));
        assert!(!profile.drifted_from_baseline(&initial));
        assert!(!profile.drifted_from_baseline(&unknown));
        fs::remove_file(&marker).unwrap();
        assert_eq!(
            profile.report().profile_fingerprint,
            initial.profile_fingerprint
        );
        fake(root.path(), "node", "echo v22.0.0", 0o700);
        assert_ne!(
            profile.report().profile_fingerprint,
            initial.profile_fingerprint
        );
    }

    #[test]
    fn startup_cold_probe_recovers_before_publishing_baseline() {
        let root = crate::test_tmp::tempdir().unwrap();
        let marker = root.path().join("warmed");
        // The first owned probe times out after recording its cold launch;
        // subsequent invocations succeed without changing executable identity.
        fake(
            root.path(),
            "node",
            &format!(
            "if [ ! -f {marker:?} ]; then echo warm > {marker:?}; /bin/sleep 30; fi\necho v22.0.0"
        ),
            0o700,
        );
        let profile = patient(Profile::load(root.path(), &env(root.path())).unwrap());
        let initial = profile.startup_report();
        assert!(matches!(
            initial.tools["node"],
            ToolObservation::Available { .. }
        ));
        let live = profile.report();
        assert_eq!(live.tools["node"], initial.tools["node"]);
        assert_eq!(live.profile_fingerprint, initial.profile_fingerprint);
    }

    #[test]
    fn startup_unknown_stays_honest_and_late_success_invalidates_baseline() {
        let root = crate::test_tmp::tempdir().unwrap();
        let marker = root.path().join("ready");
        fake(
            root.path(),
            "docker",
            &format!("if [ -f {marker:?} ]; then echo 27.0.0; else exit 1; fi"),
            0o700,
        );
        let profile = patient(Profile::load(root.path(), &env(root.path())).unwrap());
        let initial = profile.startup_report();
        assert_eq!(initial.tools["docker"], ToolObservation::Unknown);
        assert_eq!(initial.tools["node"], ToolObservation::Unavailable);
        assert!(super::super::capability::missing_with_installable(
            &super::super::capability::ExecutionRequirements::default(),
            Some(&initial),
            None
        )
        .is_empty());
        fs::write(marker, "ready").unwrap();
        let live = profile.report();
        assert!(matches!(
            live.tools["docker"],
            ToolObservation::Available { .. }
        ));
        assert_ne!(live.profile_fingerprint, initial.profile_fingerprint);
    }

    #[test]
    fn startup_limits_are_pinned() {
        assert_eq!(PROBE_TIMEOUT, Duration::from_millis(300));
        assert_eq!(
            STARTUP_PROBES,
            StartupProbes {
                call: Duration::from_millis(2_000),
                total: Duration::from_millis(5_000),
                attempts: 3,
            }
        );
        let clock = StartupClock::start(STARTUP_PROBES);
        assert_eq!(clock.call_deadline(), Duration::from_millis(2_000));
        // Out of shared time, a call still gets the live deadline and no more.
        let spent = StartupClock::start(StartupProbes {
            call: Duration::from_millis(2_000),
            total: Duration::ZERO,
            attempts: 3,
        });
        assert!(spent.remaining().is_zero());
        assert_eq!(spent.call_deadline(), PROBE_TIMEOUT);
        assert!(spent.repeat_deadline().is_zero());
        assert_eq!(clock.repeat_deadline(), Duration::from_millis(2_000));
    }

    #[test]
    fn callers_that_find_the_profile_stale_together_share_one_measurement() {
        let root = crate::test_tmp::tempdir().unwrap();
        fake(root.path(), "node", "/bin/sleep 0.3\necho v22.0.0", 0o700);
        let profile = patient(Profile::load(root.path(), &env(root.path())).unwrap());
        let answers: Vec<_> = std::thread::scope(|scope| {
            let callers: Vec<_> = (0..6)
                .map(|_| scope.spawn(|| profile.accepted_profile()))
                .collect();
            callers.into_iter().map(|c| c.join().unwrap()).collect()
        });
        assert_eq!(profile.measurements.load(Ordering::SeqCst), 1);
        assert!(answers.iter().all(|a| a == &answers[0]));
        // A drift is measured again, once more.
        fake(root.path(), "node", "echo v20.0.0", 0o700);
        profile.accepted_profile();
        assert_eq!(profile.measurements.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn startup_probes_run_side_by_side() {
        let root = crate::test_tmp::tempdir().unwrap();
        // Four tools that each take 600ms to answer: one after the other
        // that is 2.4s, side by side about one call.
        for tool in ["node", "git", "go", "ruby"] {
            fake(root.path(), tool, "/bin/sleep 0.6\necho v22.0.0", 0o700);
        }
        let profile = patient(Profile::load(root.path(), &env(root.path())).unwrap());
        let at = Instant::now();
        let report = profile.measured_report(Some(StartupProbes {
            call: Duration::from_secs(5),
            total: Duration::from_secs(10),
            attempts: 3,
        }));
        assert!(
            at.elapsed() < Duration::from_millis(2_000),
            "{:?}",
            at.elapsed()
        );
        // Each was measured to an answer, none timed out.
        assert!(matches!(
            report.tools["node"],
            ToolObservation::Available { .. }
        ));
    }

    fn calls(file: &Path) -> usize {
        fs::read_to_string(file).map_or(0, |text| text.lines().count())
    }

    #[test]
    fn startup_repeats_only_timeouts_within_its_bounds_and_late_success_is_drift() {
        let root = crate::test_tmp::tempdir().unwrap();
        let node_calls = root.path().join("node-calls");
        let ready = root.path().join("ready");
        // node never answers in time until `ready`.
        fake(
            root.path(),
            "node",
            &format!(
                "echo call >> {node_calls:?}\nif [ ! -f {ready:?} ]; then /bin/sleep 30; fi\necho v22.0.0"
            ),
            0o700,
        );
        let profile = patient(Profile::load(root.path(), &env(root.path())).unwrap());
        let at = Instant::now();
        let initial = profile.measured_report(Some(StartupProbes {
            call: Duration::from_millis(400),
            total: Duration::from_secs(20),
            attempts: 3,
        }));
        // Three calls waited 400ms each (the time says at least three, the
        // count at most three), and nothing waits for the shared 20s.
        assert!(at.elapsed() >= Duration::from_millis(1_200));
        assert!(at.elapsed() < Duration::from_secs(10));
        assert!(calls(&node_calls) <= 3);
        assert_eq!(initial.tools["node"], ToolObservation::Unknown);

        // Shared time already spent: one call with the live deadline, no repeat.
        let other = crate::test_tmp::tempdir().unwrap();
        let other_calls = other.path().join("node-calls");
        fake(
            other.path(),
            "node",
            &format!("echo call >> {other_calls:?}\n/bin/sleep 30"),
            0o700,
        );
        let spent = Profile::load(other.path(), &env(other.path())).unwrap();
        let at = Instant::now();
        let report = spent.measured_report(Some(StartupProbes {
            call: Duration::from_secs(20),
            total: Duration::ZERO,
            attempts: 3,
        }));
        assert!(at.elapsed() >= PROBE_TIMEOUT);
        assert!(at.elapsed() < Duration::from_secs(10));
        assert!(calls(&other_calls) <= 1);
        assert_eq!(report.tools["node"], ToolObservation::Unknown);

        // Still unknown after every repeat: the baseline says so, and an
        // answer after it is drift, exactly as for a failed probe.
        fs::write(&ready, "ready").unwrap();
        let live = profile.report();
        assert!(matches!(
            live.tools["node"],
            ToolObservation::Available { .. }
        ));
        assert_ne!(live.profile_fingerprint, initial.profile_fingerprint);
        assert_eq!(
            profile.identity_failure_message(&live),
            "worker profile gained a native observation"
        );
    }

    #[test]
    fn a_tool_that_never_answers_does_not_use_up_the_repeats_of_the_others() {
        let root = crate::test_tmp::tempdir().unwrap();
        // node comes first and times out in every pass; git needs longer than
        // the live deadline, well inside one startup call.
        fake(root.path(), "node", "/bin/sleep 30", 0o700);
        fake(
            root.path(),
            "git",
            "/bin/sleep 0.6\necho 'git version 2.40.0'",
            0o700,
        );
        let profile = Profile::load(root.path(), &env(root.path())).unwrap();
        let report = profile.startup_report();
        assert_eq!(report.tools["node"], ToolObservation::Unknown);
        assert!(matches!(
            &report.tools["git"],
            ToolObservation::Available { .. }
        ));
    }

    #[test]
    fn startup_takes_a_failure_as_final_at_once() {
        let root = crate::test_tmp::tempdir().unwrap();
        let docker_calls = root.path().join("docker-calls");
        fake(
            root.path(),
            "docker",
            &format!("echo call >> {docker_calls:?}\nexit 1"),
            0o700,
        );
        let profile = Profile::load(root.path(), &env(root.path())).unwrap();
        // The call has all the time it could need, so it ends by failing.
        let report = profile.measured_report(Some(StartupProbes {
            call: Duration::from_secs(30),
            total: Duration::from_secs(60),
            attempts: 3,
        }));
        assert_eq!(report.tools["docker"], ToolObservation::Unknown);
        assert_eq!(calls(&docker_calls), 1);
    }

    #[test]
    fn a_cold_required_tool_is_measured_at_load_and_a_silent_one_is_refused() {
        let root = crate::test_tmp::tempdir().unwrap();
        let warmed = root.path().join("warmed");
        fake(
            root.path(),
            "node",
            &format!(
                "if [ ! -f {warmed:?} ]; then echo warm > {warmed:?}; /bin/sleep 30; fi\necho v22.0.0"
            ),
            0o700,
        );
        write_profile(root.path(), "node22", "required_tools = [\"node\"]\n");
        // The first call runs out of the startup deadline; the repeat answers.
        let profile = Profile::load(root.path(), &env(root.path())).unwrap();
        assert!(profile.required_tools().contains("node"));
        fake(root.path(), "node", "exit 1", 0o700);
        assert_eq!(
            Profile::load(root.path(), &env(root.path())).unwrap_err(),
            "required worker profile tool node unavailable"
        );
    }

    /// The startup measurement's stages run side by side: a tool on PATH and
    /// the installs of a version manager that both never answer cost the
    /// longest stage (installs, 8s), not the sum (5s + 8s).
    #[test]
    fn the_startup_measurement_waits_for_its_longest_stage_not_the_sum() {
        let root = crate::test_tmp::tempdir().unwrap();
        fake(root.path(), "node", "/bin/sleep 30", 0o700);
        for minor in 0..5 {
            let bin = root
                .path()
                .join(format!(".nodenv/versions/20.{minor}.0/bin"));
            fs::create_dir_all(&bin).unwrap();
            fake(&bin, "node", "/bin/sleep 30", 0o700);
        }
        write_profile(root.path(), "node22", "");
        let mut env = env(root.path());
        env.insert("HOMEBREW_PREFIX".into(), "/nonexistent".into());
        let profile = Profile::load(root.path(), &env).unwrap();
        let started = Instant::now();
        let report = profile.startup_report();
        let spent = started.elapsed();
        assert_eq!(report.tools["node"], ToolObservation::Unknown);
        assert!(spent < Duration::from_millis(11_500), "took {spent:?}");
    }

    /// The first startup measurement takes the required tools as `load`
    /// measured them: a required tool is called once, not twice.
    #[test]
    fn the_startup_report_reuses_the_required_tools_load_measured() {
        let root = crate::test_tmp::tempdir().unwrap();
        let node_calls = root.path().join("node-calls");
        fake(
            root.path(),
            "node",
            &format!("echo call >> {node_calls:?}\necho v22.0.0"),
            0o700,
        );
        write_profile(root.path(), "node22", "required_tools = [\"node\"]\n");
        let profile = Profile::load(root.path(), &env(root.path())).unwrap();
        assert_eq!(calls(&node_calls), 1);
        let report = profile.startup_report();
        assert!(matches!(
            report.tools["node"],
            ToolObservation::Available { .. }
        ));
        assert_eq!(calls(&node_calls), 1);
    }

    /// A required tool whose calls never return is refused with the file it
    /// was stuck on, so a hang is attributable.
    #[test]
    fn a_stuck_required_tool_is_refused_with_its_path() {
        let root = crate::test_tmp::tempdir().unwrap();
        fake(root.path(), "node", "/bin/sleep 30", 0o700);
        write_profile(root.path(), "node22", "required_tools = [\"node\"]\n");
        let error = Profile::load(root.path(), &env(root.path())).unwrap_err();
        let path = root.path().join("node");
        assert_eq!(
            error,
            format!(
                "required worker profile tool node unavailable ({} did not answer in time)",
                path.display()
            )
        );
    }

    #[test]
    fn initially_unknown_probe_requires_new_identity_when_it_becomes_known() {
        let root = crate::test_tmp::tempdir().unwrap();
        let marker = root.path().join("probe-mode");
        fake(root.path(), "node", &format!(
            "case $(/bin/cat {marker:?} 2>/dev/null) in known) echo v22.0.0;; changed) echo v20.0.0;; *) exit 1;; esac"
        ), 0o700);
        let profile = patient(Profile::load(root.path(), &env(root.path())).unwrap());
        let initial = profile.report();
        assert_eq!(initial.tools["node"], ToolObservation::Unknown);
        fs::write(&marker, "known").unwrap();
        let recovered = profile.clone().report();
        assert!(matches!(
            recovered.tools["node"],
            ToolObservation::Available { .. }
        ));
        assert_ne!(recovered.profile_fingerprint, initial.profile_fingerprint);
        assert_eq!(
            profile.identity_failure_message(&recovered),
            "worker profile gained a native observation"
        );
        fs::write(&marker, "changed").unwrap();
        assert_ne!(
            profile.report().profile_fingerprint,
            initial.profile_fingerprint
        );
    }

    /// A Flutter checkout's `bin/dart` is a launcher script that may install
    /// before it answers, so it is never run: the Dart SDK it would run is
    /// measured from the checkout's cache, reached here through a symlinked
    /// PATH directory, when the cache was built for the checkout's engine.
    #[test]
    fn a_flutter_dart_launcher_is_measured_by_its_current_sdk_cache() {
        let root = crate::test_tmp::tempdir().unwrap();
        let bin = root.path().join("flutter").join("bin");
        let sdk = bin.join("cache").join("dart-sdk");
        fs::create_dir_all(sdk.join("bin")).unwrap();
        fs::create_dir_all(bin.join("internal")).unwrap();
        let marker = root.path().join("launched");
        fake(
            &bin,
            "dart",
            &format!("printf launched > {marker:?}; echo 'Dart SDK version: 9.9.9'"),
            0o700,
        );
        // Any native executable stands for the SDK's binary: it is not run.
        fs::copy("/bin/echo", sdk.join("bin").join("dart")).unwrap();
        fs::write(sdk.join("version"), "3.5.2\n").unwrap();
        fs::write(bin.join("internal").join("engine.version"), "e1\n").unwrap();
        fs::write(bin.join("cache").join("engine-dart-sdk.stamp"), "e1\n").unwrap();
        let link = root.path().join("on-path");
        symlink(&bin, &link).unwrap();
        let mut environment = env(root.path());
        environment.insert("PATH".into(), link.to_str().unwrap().into());
        let p = patient(Profile::load(root.path(), &environment).unwrap());
        let ToolObservation::Available { version, .. } = p.probe("dart") else {
            panic!("dart: {:?}", p.probe("dart"));
        };
        assert_eq!(version, "3.5.2");
        assert!(!marker.exists(), "the launcher ran");
        // A cache built for another engine is what the launcher would rebuild.
        fs::write(bin.join("cache").join("engine-dart-sdk.stamp"), "e0\n").unwrap();
        assert_eq!(p.probe("dart"), ToolObservation::Unknown);
        fs::write(bin.join("cache").join("engine-dart-sdk.stamp"), "e1").unwrap();
        fs::write(sdk.join("version"), "unknown\n").unwrap();
        assert_eq!(p.probe("dart"), ToolObservation::Unknown);
        fs::write(sdk.join("version"), "3.5.2").unwrap();
        assert!(matches!(p.probe("dart"), ToolObservation::Available { .. }));
        // A script in place of the SDK binary is not measured either.
        fake(
            &sdk.join("bin"),
            "dart",
            "echo 'Dart SDK version: 3.5.2'",
            0o700,
        );
        assert_eq!(p.probe("dart"), ToolObservation::Unknown);
        fs::remove_dir_all(sdk).unwrap();
        assert_eq!(p.probe("dart"), ToolObservation::Unknown);
        fs::remove_file(bin.join("internal").join("engine.version")).unwrap();
        assert_eq!(p.probe("dart"), ToolObservation::Unknown);
        assert!(!marker.exists(), "the launcher ran");
    }

    /// A Flutter checkout's `bin/flutter` launcher may install before it
    /// answers, so it is never run: its version is the checkout's stamp
    /// (`bin/cache/flutter.version.json`), taken only while the stamp's
    /// revision is the checkout's current commit.
    #[test]
    fn a_flutter_launcher_is_measured_by_its_current_version_stamp() {
        const SHA: &str = "abaf9c523780a608bd46686fd5e53740a07077f8";
        const OTHER: &str = "0123456789abcdef0123456789abcdef01234567";
        let root = crate::test_tmp::tempdir().unwrap();
        let sdk = root.path().join("flutter");
        let bin = sdk.join("bin");
        let git = sdk.join(".git");
        fs::create_dir_all(bin.join("cache")).unwrap();
        fs::create_dir_all(git.join("refs").join("heads")).unwrap();
        let marker = root.path().join("launched");
        fake(
            &bin,
            "flutter",
            &format!("printf launched > {marker:?}; echo 'Flutter 9.9.9'"),
            0o700,
        );
        let stamp = bin.join("cache").join("flutter.version.json");
        let write_stamp = |revision: &str| {
            fs::write(
                &stamp,
                format!(
                    "{{\"frameworkVersion\": \"3.47.7\", \"channel\": \"stable\", \
                     \"frameworkRevision\": \"{revision}\"}}\n"
                ),
            )
            .unwrap();
        };
        write_stamp(SHA);
        let head = git.join("HEAD");
        let loose = git.join("refs").join("heads").join("stable");
        let packed = git.join("packed-refs");
        fs::write(&head, "ref: refs/heads/stable\n").unwrap();
        fs::write(&loose, format!("{SHA}\n")).unwrap();
        let link = root.path().join("on-path");
        symlink(&bin, &link).unwrap();
        let mut environment = env(root.path());
        environment.insert("PATH".into(), link.to_str().unwrap().into());
        let p = patient(Profile::load(root.path(), &environment).unwrap());
        let version = |p: &Profile| match p.probe("flutter") {
            ToolObservation::Available { version, .. } => Some(version),
            ToolObservation::Unknown => None,
            other => panic!("flutter: {other:?}"),
        };
        // Current stamp, loose ref.
        assert_eq!(version(&p).as_deref(), Some("3.47.7"));
        // A stale stamp is what the launcher would rewrite.
        write_stamp(OTHER);
        assert_eq!(version(&p), None);
        write_stamp(SHA);
        // Packed ref, with a peeled tag line and a comment around it.
        fs::remove_file(&loose).unwrap();
        assert_eq!(version(&p), None, "no ref at all");
        fs::write(
            &packed,
            format!(
                "# pack-refs with: peeled fully-peeled sorted \n\
                 {OTHER} refs/heads/beta\n\
                 {SHA} refs/heads/stable\n\
                 ^{OTHER}\n\
                 {OTHER} refs/heads/stable-old\n"
            ),
        )
        .unwrap();
        assert_eq!(version(&p).as_deref(), Some("3.47.7"));
        // A loose ref wins over packed-refs.
        fs::write(&loose, format!("{OTHER}\n")).unwrap();
        assert_eq!(version(&p), None);
        fs::remove_file(&loose).unwrap();
        // Detached HEAD names the commit directly.
        fs::write(&head, format!("{SHA}\n")).unwrap();
        assert_eq!(version(&p).as_deref(), Some("3.47.7"));
        fs::write(&head, format!("{}\n", &SHA[..12])).unwrap();
        assert_eq!(version(&p), None, "an abbreviated commit");
        fs::write(&head, "ref: refs/../../escape\n").unwrap();
        assert_eq!(version(&p), None);
        fs::write(&head, format!("{SHA}\n")).unwrap();
        // Malformed, oversized, incomplete and missing stamps.
        fs::write(&stamp, "{\"frameworkVersion\": ").unwrap();
        assert_eq!(version(&p), None);
        fs::write(&stamp, format!("{{\"frameworkRevision\": \"{SHA}\"}}")).unwrap();
        assert_eq!(version(&p), None);
        fs::write(
            &stamp,
            format!("{{\"frameworkVersion\": \"unknown\", \"frameworkRevision\": \"{SHA}\"}}"),
        )
        .unwrap();
        assert_eq!(version(&p), None);
        write_stamp(SHA);
        let mut big = fs::read_to_string(&stamp).unwrap();
        big.push_str(&" ".repeat(64 * 1024));
        fs::write(&stamp, big).unwrap();
        assert_eq!(version(&p), None);
        fs::remove_file(&stamp).unwrap();
        assert_eq!(version(&p), None);
        write_stamp(SHA);
        assert_eq!(version(&p).as_deref(), Some("3.47.7"));
        // Without a checkout there is no current commit to compare with.
        fs::remove_dir_all(&git).unwrap();
        assert_eq!(version(&p), None);
        fs::write(&git, "gitdir: elsewhere\n").unwrap();
        assert_eq!(version(&p), None);
        assert!(!marker.exists(), "the launcher ran");
    }

    #[test]
    fn probe_failures_and_docker_info_are_not_available() {
        let root = crate::test_tmp::tempdir().unwrap();
        fake(root.path(), "node", "echo v22.0.0", 0o600);
        let p = Profile::load(root.path(), &env(root.path())).unwrap();
        // Deadlines are measured with the live one; answers that only have
        // to arrive are read through a clone that waits for a loaded host.
        let answers = patient(p.clone());
        assert_eq!(p.probe("node"), ToolObservation::Unavailable);
        for (key, value) in INSTALL_GUARDS {
            assert_eq!(p.environment().get(*key).map(String::as_str), Some(*value));
        }
        assert!(p
            .execution_environment(&[("RUSTUP_AUTO_INSTALL".into(), "1".into())].into())
            .is_err());
        let marker = root.path().join("implicit-install");
        for tool in ["flutter", "dart"] {
            fake(
                root.path(),
                tool,
                &format!("printf bootstrap > {:?}; echo 3.0.0", marker),
                0o700,
            );
            assert_eq!(p.probe(tool), ToolObservation::Unknown);
            assert!(!marker.exists());
        }
        fake(root.path(), "node", "echo malformed22", 0o700);
        assert_eq!(p.probe("node"), ToolObservation::Unknown);
        fake(root.path(), "node", "echo malformed", 0o700);
        assert_eq!(p.probe("node"), ToolObservation::Unknown);
        // Each busy loop ends with this test process, whatever its probe does.
        let owner = std::process::id();
        fake(
            root.path(),
            "node",
            &format!("while kill -0 {owner} 2>/dev/null; do :; done"),
            0o700,
        );
        let at = Instant::now();
        assert_eq!(p.probe("node"), ToolObservation::Unknown);
        assert!(at.elapsed() < Duration::from_secs(2));
        fake(
            root.path(),
            "node",
            &format!("while kill -0 {owner} 2>/dev/null; do echo floodfloodfloodflood; done"),
            0o700,
        );
        assert_eq!(p.probe("node"), ToolObservation::Unknown);
        fake(root.path(), "docker", "echo 28.0.0; exit 1", 0o700);
        assert_eq!(p.probe("docker"), ToolObservation::Unknown);
        fake(
            root.path(),
            "docker",
            "test \"$1\" = info || exit 1; echo 28.0.0",
            0o700,
        );
        assert_available(&answers, "docker");
        fake(root.path(), "xcodebuild", "echo 'Xcode 16.2'", 0o700);
        fake(root.path(), "xcrun", "exit 1", 0o700);
        assert_eq!(p.probe("xcode"), ToolObservation::Unknown);
        let sdk = root.path().join("sdk");
        fs::create_dir(&sdk).unwrap();
        fake(
            root.path(),
            "xcrun",
            &format!("printf '%s' {:?}", sdk),
            0o700,
        );
        assert_available(&answers, "xcode");
        fake(root.path(), "node", "echo v22.0.0 >&2", 0o700);
        assert_available(&answers, "node");
        fake(
            root.path(),
            "node",
            &format!("(while kill -0 {owner} 2>/dev/null; do :; done) &\necho v22.0.0"),
            0o700,
        );
        // The answer is taken when the leader exits, not when its busy
        // descendant would: well inside even the patient deadline.
        let at = Instant::now();
        assert_available(&answers, "node");
        assert!(at.elapsed() < Duration::from_secs(2));
    }
    /// A nested task-traffic-controller finds its ledger through `HOME` and
    /// `XDG_STATE_HOME`: a command gets the worker's values and cannot
    /// replace them, with or without an explicit profile.
    #[test]
    fn a_command_keeps_the_state_home_of_the_worker() {
        let set = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let dir = crate::test_tmp::tempdir().unwrap();
        let mut with_state = env(dir.path());
        with_state.insert("XDG_STATE_HOME".into(), "/state".into());
        // The default profile: the worker has none, so a command has none.
        let step = |p: &Profile| p.execution_environment(&BTreeMap::new()).unwrap();
        let unset = Profile::load(dir.path(), &env(dir.path())).unwrap();
        assert!(!step(&unset).contains_key("XDG_STATE_HOME"));
        assert!(unset
            .execution_environment(&set(&[("XDG_STATE_HOME", "/other")]))
            .is_err());
        // The worker has one: passed on, and only as it is.
        let given = Profile::load(dir.path(), &with_state).unwrap();
        assert_eq!(step(&given)["XDG_STATE_HOME"], "/state");
        // It is the scope's, not the toolchain's; the worker's own helpers
        // run with both.
        assert!(!given.environment().contains_key("XDG_STATE_HOME"));
        assert_eq!(given.scope_environment()["XDG_STATE_HOME"], "/state");
        assert_eq!(given.host_environment(), step(&given));
        assert_eq!(given.host_environment()["XDG_STATE_HOME"], "/state");
        assert!(given
            .execution_environment(&set(&[("XDG_STATE_HOME", "/other")]))
            .is_err());
        assert_eq!(
            given
                .execution_environment(&set(&[("XDG_STATE_HOME", "/state")]))
                .unwrap()["XDG_STATE_HOME"],
            "/state"
        );
        // An explicit profile that does not list it still passes it on, and
        // one that lists it cannot give it a value of its own.
        write_profile(dir.path(), "node22", "allowed_env = [\"OTHER\"]");
        let explicit = Profile::load(dir.path(), &with_state).unwrap();
        assert_eq!(step(&explicit)["XDG_STATE_HOME"], "/state");
        assert!(explicit
            .execution_environment(&set(&[("XDG_STATE_HOME", "/other")]))
            .is_err());
        write_profile(
            dir.path(),
            "node22",
            "allowed_env = [\"XDG_STATE_HOME\"]\n[profiles.node22.env]\nXDG_STATE_HOME = \"/mine\"",
        );
        assert!(Profile::load(dir.path(), &with_state).is_err());
    }
    /// The configuration of a nested task-traffic-controller follows
    /// `XDG_CONFIG_HOME`: a command gets the worker's value, explicit profile
    /// or not, and cannot replace it.
    #[test]
    fn a_command_keeps_the_config_home_of_the_worker() {
        let set = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let dir = crate::test_tmp::tempdir().unwrap();
        let mut with_config = env(dir.path());
        with_config.insert("XDG_CONFIG_HOME".into(), "/config".into());
        let step = |p: &Profile| p.execution_environment(&BTreeMap::new()).unwrap();
        let default = Profile::load(dir.path(), &with_config).unwrap();
        assert_eq!(step(&default)["XDG_CONFIG_HOME"], "/config");
        assert!(!default.environment().contains_key("XDG_CONFIG_HOME"));
        assert!(default
            .execution_environment(&set(&[("XDG_CONFIG_HOME", "/other")]))
            .is_err());
        write_profile(dir.path(), "node22", "allowed_env = [\"OTHER\"]");
        let explicit = Profile::load(dir.path(), &with_config).unwrap();
        assert_eq!(step(&explicit)["XDG_CONFIG_HOME"], "/config");
        assert_eq!(
            explicit
                .execution_environment(&set(&[("XDG_CONFIG_HOME", "/config")]))
                .unwrap()["XDG_CONFIG_HOME"],
            "/config"
        );
        assert!(explicit
            .execution_environment(&set(&[("XDG_CONFIG_HOME", "/other")]))
            .is_err());
        // Unset for the worker means unset for the command.
        let unset = Profile::load(dir.path(), &env(dir.path())).unwrap();
        assert!(!step(&unset).contains_key("XDG_CONFIG_HOME"));
        write_profile(
            dir.path(),
            "node22",
            "allowed_env = [\"XDG_CONFIG_HOME\"]\n[profiles.node22.env]\nXDG_CONFIG_HOME = \"/mine\"",
        );
        assert!(Profile::load(dir.path(), &with_config).is_err());
    }
    /// A nested `task-traffic-controller exec` runs under its step's entry
    /// (spec chapter 14): every command is told so, and cannot say otherwise.
    #[test]
    fn a_command_is_told_to_inherit_and_cannot_change_it() {
        let set = |k: &str, v: &str| BTreeMap::from([(k.to_string(), v.to_string())]);
        let dir = crate::test_tmp::tempdir().unwrap();
        let mut worker = env(dir.path());
        // What the worker's own shell said does not reach a command.
        worker.insert("TASK_TRAFFIC_CONTROLLER_NESTED".into(), "admit".into());
        let check = |profile: &Profile| {
            let step = profile.execution_environment(&BTreeMap::new()).unwrap();
            assert_eq!(step["TASK_TRAFFIC_CONTROLLER_NESTED"], "inherit");
            assert!(!profile
                .environment()
                .contains_key("TASK_TRAFFIC_CONTROLLER_NESTED"));
            assert!(profile
                .execution_environment(&set("TASK_TRAFFIC_CONTROLLER_NESTED", "admit"))
                .is_err());
            assert!(profile
                .execution_environment(&set("TASK_TRAFFIC_CONTROLLER_NESTED", "inherit"))
                .is_ok());
        };
        check(&Profile::load(dir.path(), &worker).unwrap());
        write_profile(
            dir.path(),
            "node22",
            "allowed_env = [\"TASK_TRAFFIC_CONTROLLER_NESTED\"]",
        );
        check(&Profile::load(dir.path(), &worker).unwrap());
        write_profile(
            dir.path(),
            "node22",
            "allowed_env = [\"TASK_TRAFFIC_CONTROLLER_NESTED\"]\n[profiles.node22.env]\nTASK_TRAFFIC_CONTROLLER_NESTED = \"admit\"",
        );
        assert!(Profile::load(dir.path(), &worker).is_err());
    }
    /// The scope variables are no part of what a worker is: a worker that
    /// gains, loses or moves `XDG_STATE_HOME` / `XDG_CONFIG_HOME` keeps its
    /// digest and its fingerprint, so what it accepted before stays valid.
    #[test]
    fn the_scope_variables_do_not_change_the_identity_of_a_profile() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let plain = env(dir.path());
        let mut moved = plain.clone();
        moved.insert("XDG_STATE_HOME".into(), "/state".into());
        moved.insert("XDG_CONFIG_HOME".into(), "/config".into());
        moved.insert("TASK_TRAFFIC_CONTROLLER_NESTED".into(), "admit".into());
        let mut other = plain.clone();
        other.insert("ORDINARY".into(), "x".into());
        let identity = |retained: &BTreeMap<String, String>| {
            let profile = Profile::load(dir.path(), retained).unwrap();
            (
                profile.definition_digest().clone(),
                profile.startup_report().profile_fingerprint,
                profile.environment().clone(),
            )
        };
        // The default profile, then an explicit one that lists them, then
        // one that does not.
        for extra in [
            None,
            Some("allowed_env = [\"XDG_STATE_HOME\", \"XDG_CONFIG_HOME\", \"ORDINARY\"]"),
            Some("allowed_env = [\"ORDINARY\"]"),
        ] {
            match extra {
                Some(extra) => write_profile(dir.path(), "node22", extra),
                None => assert!(!dir.path().join("profiles.toml").exists()),
            }
            assert_eq!(identity(&plain), identity(&moved), "{extra:?}");
            // An ordinary variable still is part of it.
            assert_ne!(identity(&plain).0, identity(&other).0, "{extra:?}");
        }
    }
    /// With an execution binding the command starts from the activation,
    /// which holds no scope variable; they are the worker's present ones,
    /// whatever the worker carried when the binding was accepted.
    #[test]
    fn a_bound_command_gets_the_scope_of_the_worker_not_of_the_binding() {
        use crate::toolchain::adapters::{ActivationReceipt, FileIdentity};
        use crate::toolchain::contract::ExecutionBinding;
        let set = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let dir = crate::test_tmp::tempdir().unwrap();
        let mut worker = env(dir.path());
        worker.insert("XDG_STATE_HOME".into(), "/state".into());
        let profile = Profile::load(dir.path(), &worker).unwrap();
        let binding = |environment: BTreeMap<String, String>| ExecutionBinding {
            activation: ActivationReceipt {
                base_profile: Digest::of_bytes(b"fixture"),
                frozen: Digest::of_bytes(b"fixture"),
                setup_policy: Digest::of_bytes(b"fixture"),
                installation: Digest::of_bytes(b"fixture"),
                environment,
                shell: FileIdentity {
                    path: "/bin/sh".into(),
                    digest: Digest::of_bytes(b"fixture"),
                    size: 0,
                    executable: true,
                },
                binding_digest: Digest::of_bytes(b"fixture"),
                execution_fingerprint: Digest::of_bytes(b"fixture"),
                tools: Default::default(),
            },
        };
        let bound = binding(set(&[("PATH", "/tools:/bin"), ("HOME", "/h")]));
        let env = profile
            .command_environment(Some(&bound), &set(&[("FLAG", "1")]))
            .unwrap();
        assert_eq!(
            env,
            set(&[
                ("PATH", "/tools:/bin"),
                ("HOME", "/h"),
                ("FLAG", "1"),
                ("XDG_STATE_HOME", "/state"),
                ("TASK_TRAFFIC_CONTROLLER_NESTED", "inherit"),
            ])
        );
        // A step that repeats the worker's own value is as before; one that
        // changes it is refused, as is one that changes the activation.
        assert_eq!(
            profile
                .command_environment(Some(&bound), &set(&[("XDG_STATE_HOME", "/state")]))
                .unwrap()["XDG_STATE_HOME"],
            "/state"
        );
        assert!(profile
            .command_environment(Some(&bound), &set(&[("XDG_STATE_HOME", "/other")]))
            .is_err());
        assert!(profile
            .command_environment(Some(&bound), &set(&[("XDG_CACHE_HOME", "/cache")]))
            .is_err());
        // An activation written by a worker that still carried them (or of
        // another scope) does not bring its values back.
        let stale = binding(set(&[
            ("PATH", "/tools:/bin"),
            ("XDG_STATE_HOME", "/old"),
            ("XDG_CONFIG_HOME", "/old-config"),
        ]));
        let env = profile
            .command_environment(Some(&stale), &BTreeMap::new())
            .unwrap();
        assert_eq!(env["XDG_STATE_HOME"], "/state");
        assert!(!env.contains_key("XDG_CONFIG_HOME"));
        // Without a binding it is the profile's own environment.
        assert_eq!(
            profile.command_environment(None, &set(&[("FLAG", "1")])),
            profile.execution_environment(&set(&[("FLAG", "1")]))
        );
    }
    #[test]
    fn private_input_rejects_symlinks_permissions_secrets_and_required_missing() {
        let root = crate::test_tmp::tempdir().unwrap();
        write_profile(root.path(), "node22", "required_tools = [\"node\"]");
        assert!(Profile::load(root.path(), &env(root.path())).is_err());
        write_profile(
            root.path(),
            "node22",
            "[profiles.node22.secret_refs]\nTOKEN = \"local:key\"",
        );
        assert!(Profile::load(root.path(), &env(root.path()))
            .unwrap_err()
            .contains("unsupported"));
        write_profile(root.path(), "node22", "");
        fs::set_permissions(
            root.path().join("profiles.toml"),
            fs::Permissions::from_mode(0o644),
        )
        .unwrap();
        assert!(Profile::load(root.path(), &env(root.path())).is_err());
        fs::remove_file(root.path().join("profiles.toml")).unwrap();
        symlink(root.path().join("other"), root.path().join("profiles.toml")).unwrap();
        assert!(Profile::load(root.path(), &env(root.path())).is_err());
    }
}

#[cfg(test)]
mod preparation_snapshot_tests {
    use super::*;
    #[test]
    fn preparation_snapshot_sequence_survives_missing_snapshot_and_overflow() {
        let temp = crate::test_tmp::tempdir().unwrap();
        let profile = Profile::load(
            temp.path(),
            &BTreeMap::from([
                ("PATH".into(), temp.path().to_str().unwrap().into()),
                ("SHELL".into(), "/bin/sh".into()),
            ]),
        )
        .unwrap();
        profile.report();
        let first = profile
            .completed_report
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .sequence;
        *profile.completed_report.lock().unwrap() = None;
        profile.report();
        assert!(
            profile
                .completed_report
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .sequence
                > first
        );
        profile.report_sequence.store(u64::MAX, Ordering::SeqCst);
        profile.report();
        assert!(profile.completed_report.lock().unwrap().is_none());
        profile.report();
        assert!(profile.completed_report.lock().unwrap().is_none());
        assert_eq!(profile.report_sequence.load(Ordering::SeqCst), u64::MAX);
    }
    #[test]
    fn preparation_snapshot_consumption_is_process_free_and_never_renews_age() {
        let temp = crate::test_tmp::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let shell = root.join("sh");
        fs::copy("/bin/sh", &shell).unwrap();
        let marker = root.join("ran");
        let node = root.join("node");
        fs::write(
            &node,
            format!(
                "#!/bin/sh\necho ran >> '{}'\necho v22.0.0\n",
                marker.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&node, fs::Permissions::from_mode(0o700)).unwrap();
        let profile = patient(
            Profile::load(
                &root,
                &BTreeMap::from([
                    ("PATH".into(), root.to_str().unwrap().into()),
                    ("SHELL".into(), shell.to_str().unwrap().into()),
                ]),
            )
            .unwrap(),
        );
        assert!(profile
            .preparation_snapshot(&Digest::of_bytes(b"none"))
            .is_none());
        let report = profile.report();
        let snapshot = profile.completed_report.lock().unwrap().clone().unwrap();
        let marker_before = fs::read(&marker).unwrap();
        for _ in 0..3 {
            assert!(profile
                .preparation_snapshot(&report.profile_fingerprint)
                .is_some());
        }
        assert_eq!(fs::read(&marker).unwrap(), marker_before);
        assert_eq!(
            profile
                .completed_report
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .finished_ms,
            snapshot.finished_ms
        );
        for (boot, now) in [
            ("different", snapshot.finished_ms),
            (
                snapshot.boot.as_str(),
                snapshot.finished_ms.saturating_sub(1),
            ),
            (snapshot.boot.as_str(), snapshot.finished_ms + 5001),
        ] {
            assert!(profile
                .preparation_snapshot_at(&snapshot, &report.profile_fingerprint, boot, now)
                .is_none());
        }
        assert!(profile
            .preparation_snapshot_at(
                &snapshot,
                &report.profile_fingerprint,
                &snapshot.boot,
                snapshot.finished_ms + 5000
            )
            .is_some());
        assert!(profile
            .preparation_snapshot(&Digest::of_bytes(b"wrong"))
            .is_none());
        fs::write(&node, b"changed identity").unwrap();
        assert!(profile
            .preparation_snapshot(&report.profile_fingerprint)
            .is_none());
    }
}

#[cfg(test)]
mod rustup_tests {
    use super::*;
    use std::os::unix::fs::symlink;
    fn script(path: &Path, body: &str) {
        fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    /// A toolchain directory of a fake rustup home whose `rustc` and
    /// `cargo` report `version`.
    fn toolchain(home: &Path, name: &str, version: &str) -> PathBuf {
        let bin = home.join("toolchains").join(name).join("bin");
        fs::create_dir_all(&bin).unwrap();
        script(
            &bin.join("rustc"),
            &format!("echo 'rustc {version} (fake)'"),
        );
        script(
            &bin.join("cargo"),
            &format!("echo 'cargo {version} (fake)'"),
        );
        bin
    }
    /// A profile whose rustup home is `home` (never the real one).
    fn profile(root: &Path, home: &Path) -> Profile {
        let tools = root.join("tools");
        fs::create_dir_all(&tools).unwrap();
        let env: BTreeMap<String, String> = [
            ("PATH".into(), tools.to_str().unwrap().into()),
            ("HOME".into(), root.to_str().unwrap().into()),
            ("RUSTUP_HOME".into(), home.to_str().unwrap().into()),
        ]
        .into();
        patient(Profile::load(root, &env).unwrap())
    }
    /// #220 M2: a `cargo-*` in `~/.cargo/bin` off the profile PATH is
    /// present (cargo finds it), another name there is not, and its file
    /// identity is part of the profile fingerprint.
    #[test]
    fn a_cargo_tool_of_the_cargo_home_is_present_and_in_the_fingerprint() {
        let root = crate::test_tmp::tempdir().unwrap();
        let home = root.path().join("rustup");
        let before = profile(root.path(), &home).startup_report();
        let bin = root.path().join(".cargo/bin");
        fs::create_dir_all(&bin).unwrap();
        script(&bin.join("cargo-x"), "exit 0");
        script(&bin.join("just"), "exit 0");
        let after = profile(root.path(), &home).startup_report();
        assert_eq!(after.path_tools, ["cargo-x"]);
        assert_ne!(after.profile_fingerprint, before.profile_fingerprint);
        // Detection only reads.
        assert_eq!(fs::read_dir(&bin).unwrap().count(), 2);
    }
    #[test]
    fn installed_toolchains_of_this_host_are_detected_by_their_own_probe() {
        let host = rustup_host().unwrap();
        let root = crate::test_tmp::tempdir().unwrap();
        let home = root.path().join("rustup");
        toolchain(&home, &format!("1.89.0-{host}"), "1.89.0");
        toolchain(&home, &format!("nightly-{host}"), "1.93.0-nightly");
        // The name says 1.70.0, the binary says otherwise: the probe decides.
        toolchain(&home, &format!("1.70.0-{host}"), "1.71.1");
        // Another host, a link and a file are skipped.
        toolchain(&home, "1.88.0-x86_64-pc-windows-msvc", "1.88.0");
        let real = toolchain(&root.path().join("elsewhere"), "x", "1.87.0");
        symlink(
            real.parent().unwrap(),
            home.join(format!("toolchains/1.87.0-{host}")),
        )
        .unwrap();
        fs::write(home.join(format!("toolchains/1.86.0-{host}")), "").unwrap();
        // A toolchain whose cargo disagrees with its rustc is not one.
        let odd = toolchain(&home, &format!("1.85.0-{host}"), "1.85.0");
        script(&odd.join("cargo"), "echo 'cargo 1.84.0 (fake)'");
        let report = profile(root.path(), &home).startup_report();
        let found: Vec<_> = report
            .rustup
            .iter()
            .map(|r| (r.name.as_str(), r.version.as_str()))
            .collect();
        assert_eq!(
            found,
            [
                (format!("1.70.0-{host}").as_str(), "1.71.1"),
                (format!("1.89.0-{host}").as_str(), "1.89.0"),
                (format!("nightly-{host}").as_str(), "1.93.0-nightly"),
            ]
        );
        assert!(report.validate());
        // Detection only reads: no file was added to the rustup home.
        let toolchains: BTreeSet<_> = fs::read_dir(home.join("toolchains"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(toolchains.len(), 7);
    }
    #[test]
    fn at_most_sixteen_toolchains_are_probed_highest_version_first() {
        let host = rustup_host().unwrap();
        let root = crate::test_tmp::tempdir().unwrap();
        let home = root.path().join("rustup");
        for minor in 70..90 {
            toolchain(
                &home,
                &format!("1.{minor}.0-{host}"),
                &format!("1.{minor}.0"),
            );
        }
        toolchain(&home, &format!("stable-{host}"), "1.99.0");
        let candidates = rustup_candidates(&home.join("toolchains"), &host);
        assert_eq!(candidates.len(), MAX_DETECTED_RUSTUP);
        // `stable` is probed first, whatever else is installed.
        assert_eq!(candidates[0].0, format!("stable-{host}"));
        assert_eq!(candidates[1].0, format!("1.89.0-{host}"));
        assert_eq!(candidates[15].0, format!("1.75.0-{host}"));
        // The probes share one time bound, so a loaded host may find fewer;
        // never more, and never one outside the candidates.
        let report = profile(root.path(), &home).startup_report();
        assert!(!report.rustup.is_empty() && report.rustup.len() <= MAX_DETECTED_RUSTUP);
        assert!(report.rustup.iter().all(|r| r.version.as_str() >= "1.75.0"));
    }
    #[test]
    fn a_changed_or_removed_toolchain_is_drift_and_a_new_one_waits_for_restart() {
        let host = rustup_host().unwrap();
        let root = crate::test_tmp::tempdir().unwrap();
        let home = root.path().join("rustup");
        let bin = toolchain(&home, &format!("1.89.0-{host}"), "1.89.0");
        let profile = profile(root.path(), &home);
        let initial = profile.startup_report();
        assert_eq!(initial.rustup.len(), 1);
        assert_eq!(
            profile.report().profile_fingerprint,
            initial.profile_fingerprint
        );
        // Installed after the first report: not used before a restart.
        toolchain(&home, &format!("1.90.0-{host}"), "1.90.0");
        let later = profile.report();
        assert_eq!(later.rustup, initial.rustup);
        assert_eq!(later.profile_fingerprint, initial.profile_fingerprint);
        // Its cargo replaced: drift.
        fs::remove_file(bin.join("cargo")).unwrap();
        script(&bin.join("cargo"), "echo 'cargo 1.89.0 (other)'");
        assert_ne!(
            profile.report().profile_fingerprint,
            initial.profile_fingerprint
        );
        // Removed: drift.
        fs::remove_dir_all(bin.parent().unwrap()).unwrap();
        let gone = profile.report();
        assert!(gone.rustup.is_empty());
        assert_ne!(gone.profile_fingerprint, initial.profile_fingerprint);
    }
    #[test]
    fn a_worker_without_toolchains_keeps_its_identity() {
        let root = crate::test_tmp::tempdir().unwrap();
        let home = root.path().join("rustup");
        let report = profile(root.path(), &home).startup_report();
        assert!(report.rustup.is_empty());
        let json = serde_json::to_value(&report).unwrap();
        assert!(json.get("rustup").is_none());
    }

    /// Spec 22.1: a node version the user's nodenv has is in the report,
    /// as its own executable reports it. A version installed after the
    /// first report is not looked at before a restart; a changed one is
    /// drift.
    #[test]
    fn installed_node_versions_are_detected_and_a_change_is_drift() {
        let root = crate::test_tmp::tempdir().unwrap();
        let bin = root.path().join(".nodenv/versions/20.11.1/bin");
        fs::create_dir_all(&bin).unwrap();
        script(&bin.join("node"), "echo v20.11.1");
        let mut env: BTreeMap<String, String> = [
            ("PATH".into(), root.path().to_str().unwrap().into()),
            ("HOME".into(), root.path().to_str().unwrap().into()),
        ]
        .into();
        for (key, dir) in [("HOMEBREW_PREFIX", "brew"), ("MISE_DATA_DIR", "mise")] {
            env.insert(key.into(), root.path().join(dir).to_str().unwrap().into());
        }
        let profile = patient(Profile::load(root.path(), &env).unwrap());
        let initial = profile.startup_report();
        assert!(initial.validate());
        let found: Vec<_> = initial
            .installs
            .iter()
            .map(|i| {
                (
                    i.tool.as_str(),
                    i.version.as_str(),
                    i.source.as_str(),
                    &i.bin,
                )
            })
            .collect();
        assert_eq!(found, [("node", "20.11.1", "nodenv", &bin)]);
        let later = root.path().join(".nodenv/versions/22.1.0/bin");
        fs::create_dir_all(&later).unwrap();
        script(&later.join("node"), "echo v22.1.0");
        let again = profile.report();
        assert_eq!(again.installs, initial.installs);
        assert_eq!(again.profile_fingerprint, initial.profile_fingerprint);
        script(&bin.join("node"), "echo v20.11.2");
        let changed = profile.report();
        assert_eq!(changed.installs[0].version, "20.11.2");
        assert_ne!(changed.profile_fingerprint, initial.profile_fingerprint);
    }

    /// A fake worker PATH: only executable `cargo-*` and listed names are
    /// reported, a link is followed, the first directory wins, nothing runs.
    #[test]
    fn path_tools_are_the_executable_setup_names_on_the_profile_path() {
        use std::os::unix::fs::PermissionsExt;
        let dir = crate::test_tmp::tempdir().unwrap();
        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        fs::create_dir_all(&a).unwrap();
        fs::create_dir_all(&b).unwrap();
        let tool = |at: &Path, name: &str, mode: u32| {
            // A script that would leave a mark if anything ran it.
            let mark = dir.path().join("ran");
            fs::write(
                at.join(name),
                format!("#!/bin/sh\ntouch {}\n", mark.display()),
            )
            .unwrap();
            fs::set_permissions(at.join(name), fs::Permissions::from_mode(mode)).unwrap();
        };
        tool(&a, "cargo-llvm-cov", 0o755);
        tool(&a, "cargo-plain", 0o644);
        tool(&a, "node", 0o755);
        tool(&b, "just", 0o755);
        fs::create_dir_all(b.join("cargo-dir")).unwrap();
        symlink(a.join("cargo-llvm-cov"), b.join("cargo-linked")).unwrap();
        let missing = dir.path().join("missing");
        let got = path_tools(&[a, missing, b]);
        assert_eq!(got.names, vec!["cargo-linked", "cargo-llvm-cov", "just"]);
        assert!(got.unreadable.is_empty(), "{:?}", got.unreadable);
        assert!(!dir.path().join("ran").exists());
    }

    /// A PATH directory whose listing never returns (a macOS privacy prompt
    /// for ~/Documents) does not hold the measurement past its deadline: it
    /// is reported unreadable, its tools are not offered, the other
    /// directories still count, and a repeat starts no second reader.
    #[test]
    fn a_path_directory_that_never_answers_is_skipped_at_the_deadline() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let (stuck, fine) = (dir.path().join("protected"), dir.path().join("fine"));
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let wait = Arc::new(Mutex::new(wait));
        let blocked = stuck.clone();
        let read = move |d: &Path| {
            if d == blocked {
                // Released when the test ends, so a reverted fix fails the
                // elapsed assert instead of hanging the suite.
                let _ = wait.lock().unwrap().recv_timeout(Duration::from_secs(30));
                return Some(vec!["cargo-hidden".to_string()]);
            }
            Some(vec!["just".to_string()])
        };
        let limit = Duration::from_millis(200);
        let path = [stuck.clone(), fine];
        for _ in 0..2 {
            let at = Instant::now();
            let got = path_tools_with(&path, limit, read.clone());
            assert!(at.elapsed() < Duration::from_secs(5), "{:?}", at.elapsed());
            assert_eq!(got.names, vec!["just"]);
            assert_eq!(got.unreadable, vec![stuck.clone()]);
        }
        assert_eq!(
            super::tests::READERS_SPAWNED.lock().unwrap().get(&stuck),
            Some(&1)
        );
        drop(release);
    }

    #[test]
    fn rustup_components_are_read_from_the_toolchain_without_host_or_preview() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let bin = dir.path().join("1.92.0-aarch64-apple-darwin/bin");
        fs::create_dir_all(&bin).unwrap();
        assert!(rustup_components(&bin, Some("aarch64-apple-darwin")).is_empty());
        let lib = bin.parent().unwrap().join("lib/rustlib");
        fs::create_dir_all(&lib).unwrap();
        fs::write(
            lib.join("components"),
            "rustc-aarch64-apple-darwin\nllvm-tools-preview-aarch64-apple-darwin\ncargo-aarch64-apple-darwin\nbad name\nrustc-aarch64-apple-darwin\n",
        )
        .unwrap();
        assert_eq!(
            rustup_components(&bin, Some("aarch64-apple-darwin")),
            vec!["cargo", "llvm-tools", "rustc"]
        );
        let many: String = (0..100).map(|i| format!("c{i:03}\n")).collect();
        fs::write(lib.join("components"), many).unwrap();
        assert_eq!(rustup_components(&bin, None).len(), 64);
    }

    #[test]
    fn a_detected_rustup_identity_does_not_hold_the_device() {
        let host = rustup_host().unwrap();
        let root = crate::test_tmp::tempdir().unwrap();
        let home = root.path().join("rustup");
        toolchain(&home, &format!("1.89.0-{host}"), "1.89.0");
        let report = profile(root.path(), &home).startup_report();
        let found = &report.rustup[0];
        let real = fs::canonicalize(found.bin.join("rustc")).unwrap();
        let m = fs::metadata(&real).unwrap();
        let expected = Digest::of_bytes(
            &serde_json::to_vec(&(
                &real,
                None::<Digest>,
                m.ino(),
                m.len(),
                m.mtime(),
                m.mtime_nsec(),
                &found.version,
            ))
            .unwrap(),
        );
        assert_eq!(found.rustc, expected);
    }
}
