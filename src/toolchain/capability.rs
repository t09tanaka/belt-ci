//! Bounded requirements shared by placement and worker admission.
use crate::ids::Digest;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
pub const FEATURE: &str = "worker_capabilities_v1";
pub const FEATURES: &[&str] = &[
    crate::wire::PREPARATION_PROBE_FEATURE,
    crate::setup::observation_transport::FEATURE,
    FEATURE,
    crate::toolchain::contract::FEATURE,
    "blob_resume",
    "log_resume",
    crate::forecast::COMMAND_FEATURE,
    SETUP_TOOLS_FEATURE,
    SETUP_INSTALL_FEATURE,
    PREPARE_SKIP_FEATURE,
    DOCKER_ENGINE_FEATURE,
    ORIGIN_BASE_FEATURE,
];
/// The feature of a worker that gives a `belt ci` workspace the submitter's
/// `origin/<base>` (local-ci's `SourceManifest::origin_base`): an older
/// worker cannot verify a manifest that records it, so every task of such a
/// run is placed only on a worker that reports it.
pub const ORIGIN_BASE_FEATURE: &str = "origin_base_v1";

/// The features a task asks of the workers at submit (and the coordinator
/// checks before it queues the task), as it does the setup tools: a task no
/// worker can take is refused with the reason instead of waiting.
pub fn is_placement_feature(name: &str) -> bool {
    name == DOCKER_ENGINE_FEATURE || name == ORIGIN_BASE_FEATURE
}
/// The feature of a worker on which a Docker engine on this host answers in
/// the worker's environment (the doctor's `docker_resource_domain` probe):
/// a task with service containers is placed only on such a worker. Unlike
/// the other features it is reported only while the engine answers.
pub const DOCKER_ENGINE_FEATURE: &str = "docker_engine_v1";
/// The feature of a worker that leaves out of a task's workspace
/// preparation the presets the task does not set up (spec 22.1,
/// `fast-worktree add --skip-preset`): a task that skips one is placed only
/// on such a worker, since another would prepare them all.
pub const PREPARE_SKIP_FEATURE: &str = "prepare_skip_presets_v1";
/// The feature of a worker that installs a missing `cargo-*` setup tool with
/// the rust the job sets up (spec 22.1): a worker without it is a candidate
/// only for the tools on its PATH.
pub const SETUP_INSTALL_FEATURE: &str = "setup_cargo_install_v1";
/// The feature of a report that carries [`WorkerCapabilities::path_tools`]
/// and the components of each detected rustup toolchain (spec 22.1): only
/// such a report can meet a [`Requirement::Setup`] or a
/// [`Requirement::Component`].
pub const SETUP_TOOLS_FEATURE: &str = "setup_tools_v1";
/// Most names a worker reports in [`WorkerCapabilities::path_tools`].
pub const MAX_PATH_TOOLS: usize = 128;
/// Executables a setup step installs that are not named `cargo-*` (spec
/// 22.1): a worker reports these, and every `cargo-*`, from its PATH.
pub const PATH_TOOL_NAMES: &[&str] = &[
    "just",
    "typos",
    "mdbook",
    "wasm-pack",
    "wasm-bindgen",
    "cross",
    "sccache",
    "protoc",
    "shellcheck",
    "shfmt",
    "actionlint",
    "hyperfine",
    "taplo",
    "dprint",
    "zola",
];
/// Whether `name` is one a worker reports from its PATH.
pub fn path_tool_name(name: &str) -> bool {
    valid_name(name)
        && (PATH_TOOL_NAMES.contains(&name)
            || name
                .strip_prefix("cargo-")
                .is_some_and(|rest| !rest.is_empty()))
}
/// A rust component name without its host and `-preview` suffix:
/// `llvm-tools-preview-aarch64-apple-darwin` and `llvm-tools` are both
/// `llvm-tools`.
pub fn component_name(raw: &str, host: Option<&str>) -> String {
    let mut name = raw.trim();
    if let Some(host) = host {
        if let Some(short) = name.strip_suffix(host).and_then(|n| n.strip_suffix('-')) {
            name = short;
        }
    }
    name.strip_suffix("-preview").unwrap_or(name).to_string()
}
pub const TOOLS: &[&str] = &[
    "node",
    "npm",
    "pnpm",
    "yarn",
    "rustc",
    "cargo",
    "flutter",
    "dart",
    "xcode",
    "git",
    "portool",
    "fast-worktree",
    "docker",
];
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", content = "name", rename_all = "snake_case")]
pub enum Requirement {
    Os(String),
    Arch(String),
    Tool(String),
    Feature(String),
    /// A tool the workspace's preparation runs (spec 22.1). Preparation runs
    /// with the task's activated toolchains, so a native observation or a
    /// frozen toolchain selection of its toolchain (installed or installable)
    /// meets it.
    Prepare(String),
    /// An executable a setup step of the job installs on GitHub Actions
    /// (`taiki-e/install-action`, spec 22.1): met by a worker whose profile
    /// PATH has it.
    Setup(String),
    /// A rust component a setup step adds (`components:` of
    /// `dtolnay/rust-toolchain`), without the `-preview` suffix: met by a
    /// worker whose rustup toolchain has it.
    Component(String),
    /// A `fast-worktree` preset the task's workspace preparation leaves out,
    /// because the task does not set up its tool (spec 22.1): met by a worker
    /// that reports [`PREPARE_SKIP_FEATURE`], which passes it to
    /// `fast-worktree add --skip-preset`.
    SkipPreset(String),
}
fn os(v: &str) -> Option<&str> {
    match v {
        "macos" | "linux" | "windows" => Some(v),
        _ => None,
    }
}
fn arch(v: &str) -> Option<&str> {
    match v {
        "arm64" | "aarch64" => Some("aarch64"),
        "x86_64" | "amd64" => Some("x86_64"),
        _ => None,
    }
}
impl Requirement {
    pub fn parse(value: &str) -> Result<Self, String> {
        let (prefix, name) = value.split_once(':').unwrap_or(("", value));
        let parsed = match prefix {
            "" => os(name)
                .map(|v| Self::Os(v.into()))
                .or_else(|| arch(name).map(|v| Self::Arch(v.into())))
                .or_else(|| TOOLS.contains(&name).then(|| Self::Tool(name.into()))),
            "os" => os(name).map(|v| Self::Os(v.into())),
            "arch" => arch(name).map(|v| Self::Arch(v.into())),
            "tool" => TOOLS.contains(&name).then(|| Self::Tool(name.into())),
            "feature" => FEATURES.contains(&name).then(|| Self::Feature(name.into())),
            _ => None,
        };
        parsed.ok_or_else(|| format!("unknown execution requirement {value:?}"))
    }
    pub fn validate(&self) -> bool {
        match self {
            Self::Os(v) => os(v) == Some(v.as_str()),
            Self::Arch(v) => arch(v) == Some(v.as_str()),
            Self::Tool(v) | Self::Prepare(v) => TOOLS.contains(&v.as_str()),
            Self::Feature(v) => FEATURES.contains(&v.as_str()),
            Self::Setup(v) => path_tool_name(v),
            Self::Component(v) => valid_name(v) && component_name(v, None) == *v,
            Self::SkipPreset(v) => crate::workspace::prepare_tools::is_preset(v),
        }
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionRequirements {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub requires: Vec<Requirement>,
}
impl ExecutionRequirements {
    pub fn parse(profile: Option<String>, requires: &[String]) -> Result<Self, String> {
        let requires = requires
            .iter()
            .map(|v| Requirement::parse(v))
            .collect::<Result<BTreeSet<_>, _>>()?
            .into_iter()
            .collect();
        let result = Self { profile, requires };
        result.validate()?;
        Ok(result)
    }
    pub fn is_empty(&self) -> bool {
        self.profile.is_none() && self.requires.is_empty()
    }
    /// The presets the workspace's preparation leaves out
    /// ([`Requirement::SkipPreset`]), sorted.
    pub fn skipped_presets(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .requires
            .iter()
            .filter_map(|r| match r {
                Requirement::SkipPreset(name) => Some(name.clone()),
                _ => None,
            })
            .collect();
        out.sort();
        out.dedup();
        out
    }
    /// These requirements with a [`Requirement::Prepare`] for each of
    /// `tools`: the tools the workspace's preparation runs (spec 22.1).
    pub fn with_prepare<'a>(
        mut self,
        tools: impl IntoIterator<Item = &'a String>,
    ) -> Result<Self, String> {
        let mut all: BTreeSet<Requirement> = self.requires.into_iter().collect();
        all.extend(tools.into_iter().map(|t| Requirement::Prepare(t.clone())));
        self.requires = all.into_iter().collect();
        self.validate()?;
        Ok(self)
    }
    pub fn validate(&self) -> Result<(), String> {
        if self.profile.as_ref().is_some_and(|v| !valid_name(v)) {
            return Err("invalid worker profile selector".into());
        }
        if self.requires.len() > 32 || self.requires.iter().any(|v| !v.validate()) {
            return Err("invalid or excessive execution requirements".into());
        }
        Ok(())
    }
}
pub fn valid_name(v: &str) -> bool {
    !v.is_empty()
        && v.len() <= 64
        && v.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
}
pub fn valid_version(v: &str) -> bool {
    !v.is_empty()
        && v.len() <= 192
        && v.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-+".contains(&b))
        && v.bytes().any(|b| b.is_ascii_digit())
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ToolObservation {
    Available { version: String, identity: Digest },
    Unavailable,
    Unknown,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerCapabilities {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_free_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// TTC admission budget; None means not observed.
    pub resource_budget: Option<u32>,
    /// Logical CPU cores of the worker's host; None when not observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_cores: Option<u32>,
    /// Physical memory of the worker's host in bytes; None when not observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_bytes: Option<u64>,
    pub schema_version: u32,
    pub os: String,
    pub arch: String,
    pub profile: String,
    pub profile_digest: Digest,
    pub execution_uid: u32,
    pub protocol_versions: Vec<u32>,
    pub profile_fingerprint: Digest,
    pub tools: BTreeMap<String, ToolObservation>,
    pub features: BTreeSet<String>,
    /// Rust toolchains the user's own rustup already has for this host,
    /// found read-only (spec 22.1). None when there are none, so a report
    /// without them serializes as before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rustup: Vec<DetectedRustup>,
    /// Versions of other tools the user's version managers already have
    /// (mise, nodenv, nvm, Homebrew), found read-only (spec 22.1).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub installs: Vec<DetectedInstall>,
    /// The `cargo-*` and [`PATH_TOOL_NAMES`] executables on the profile
    /// PATH, sorted (spec 22.1). A live observation like the disk: not part
    /// of the profile fingerprint.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub path_tools: Vec<String>,
}
/// Most installed tool versions a worker probes, over every manager
/// (spec 22.1).
pub const MAX_DETECTED_INSTALLS: usize = 32;
/// The tools detection looks for, with the executable that reports the
/// version and its argument.
pub const DETECTED_TOOLS: &[(&str, &str, &str)] = &[
    ("node", "node", "-v"),
    ("python", "python3", "--version"),
    ("go", "go", "version"),
    ("ruby", "ruby", "-v"),
];
/// The version managers detection reads.
pub const DETECTED_SOURCES: &[&str] = &["mise", "nodenv", "nvm", "homebrew"];
/// One installed version of a tool, as its own executable reports it.
/// `bin` is the directory that holds the executable on this worker.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DetectedInstall {
    pub tool: String,
    pub version: String,
    pub source: String,
    pub bin: std::path::PathBuf,
    pub identity: Digest,
}
/// Most installed rustup toolchains a worker probes (spec 22.1).
pub const MAX_DETECTED_RUSTUP: usize = 16;
/// One toolchain of the user's rustup, as its own `rustc -V` and `cargo -V`
/// report it. `bin` is the toolchain's `bin` directory on this worker.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DetectedRustup {
    pub name: String,
    pub version: String,
    pub bin: std::path::PathBuf,
    pub rustc: Digest,
    pub cargo: Digest,
    /// The components the toolchain has (`lib/rustlib/components`), as
    /// [`component_name`] writes them, sorted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub components: Vec<String>,
}
impl WorkerCapabilities {
    pub fn validate(&self) -> bool {
        self.schema_version == 1
            && self.protocol_versions == [1]
            && os(&self.os).is_some()
            && arch(&self.arch) == Some(self.arch.as_str())
            && valid_name(&self.profile)
            && self.tools.len() <= TOOLS.len()
            && self.tools.iter().all(|(k, v)| {
                TOOLS.contains(&k.as_str())
                    && match v {
                        ToolObservation::Available { version, .. } => valid_version(version),
                        _ => true,
                    }
            })
            && self.features.len() <= FEATURES.len()
            && self.features.iter().all(|v| FEATURES.contains(&v.as_str()))
            && self.rustup.len() <= MAX_DETECTED_RUSTUP
            && self.rustup.iter().all(|r| {
                valid_version(&r.version)
                    && !r.name.is_empty()
                    && r.name.len() <= 128
                    && r.name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                    && r.bin.is_absolute()
            })
            && self.path_tools.len() <= MAX_PATH_TOOLS
            && self.path_tools.iter().all(|t| path_tool_name(t))
            && self
                .rustup
                .iter()
                .all(|r| r.components.len() <= 64 && r.components.iter().all(|c| valid_name(c)))
            && self.installs.len() <= MAX_DETECTED_INSTALLS
            && self.installs.iter().all(|i| {
                DETECTED_TOOLS.iter().any(|(t, _, _)| *t == i.tool)
                    && DETECTED_SOURCES.contains(&i.source.as_str())
                    && valid_version(&i.version)
                    && i.bin.is_absolute()
            })
    }
}
/// The line `missing` writes for an unmet requirement.
pub fn unmet_line(requirement: &Requirement) -> String {
    match requirement {
        Requirement::Setup(name) if crate::toolchain::adapters::cargo_installable(name) => format!(
            "{name} unavailable: a setup step of the job installs it; belt installs it with cargo only for a job that sets up rust, on a worker that reports {SETUP_INSTALL_FEATURE}, or put it on the worker's PATH (`cargo install --locked {name}`)"
        ),
        Requirement::Setup(name) => format!(
            "{name} unavailable: a setup step of the job installs it, and belt installs only `cargo-*` tools; put it on the worker's PATH"
        ),
        Requirement::Component(name) => format!(
            "rust component {name} unavailable: a setup step of the job adds it; run `rustup component add {name}` on the worker"
        ),
        Requirement::SkipPreset(name) => format!(
            "{PREPARE_SKIP_FEATURE} unavailable: the task does not set up {name}, and only a worker that reports it leaves the {name} projects out of the workspace preparation; upgrade the worker"
        ),
        Requirement::Feature(name) if name == DOCKER_ENGINE_FEATURE => format!(
            "{DOCKER_ENGINE_FEATURE} unavailable: the job has service containers, and no Docker engine on the worker's host answered in its environment; start the engine (`docker info` must answer)"
        ),
        Requirement::Feature(name) if name == ORIGIN_BASE_FEATURE => format!(
            "{ORIGIN_BASE_FEATURE} unavailable: the source records the submitter's origin base branch, which only a worker that reports it gives the workspace; upgrade the worker"
        ),
        _ => format!("{requirement:?} unavailable"),
    }
}
/// The refusal of a worker whose own check of a task's requirements failed
/// where placement's passed: the two sides saw different reports (a probe
/// answered in between), not a lasting lack.
pub const PROPOSAL_REQUIREMENTS_MISMATCH: &str = "proposal worker requirements mismatch";

/// The refusal of a worker whose measured version of a baseline tool is not
/// the one the run was captured with.
pub const PROPOSAL_BASELINE_MISMATCH: &str = "proposal baseline mismatch";
/// The refusal of a worker that has no measured version of a baseline tool
/// (its probe gave no answer): no answer, not a lack.
pub const PROPOSAL_BASELINE_UNKNOWN: &str = "proposal baseline unknown";
/// How a worker's refusal begins when neither a managed install nor the tool
/// its profile measured serves a frozen selection, and no install can: a
/// lasting lack ([`toolchain_refusal`]).
pub const TOOLCHAIN_UNSERVABLE: &str = "toolchain cannot be served: ";
/// How a worker's refusal of a frozen selection begins when the reason may
/// pass (a resolve or baseline check the request still needs, an invalid
/// request, an install that failed for its own reason, no measured report).
/// Every refusal of an older build begins so too, whatever its reason, so
/// none of those counts as lasting.
pub const TOOLCHAIN_UNAVAILABLE: &str = "toolchain unavailable: ";

/// The refusal a worker gives when it cannot provide the frozen selection
/// `concrete` of `tool`: the registry refused it (`refused`), the install the
/// worker then tried refused too (`install`, when it tried), and `measured`
/// says whether the worker had a measured report to look for its own tool
/// in. Only a refusal no install can satisfy, of a variant that does not
/// depend on the request or the moment, with the install refused for such a
/// reason too and the report measured, begins with [`TOOLCHAIN_UNSERVABLE`];
/// every other begins with [`TOOLCHAIN_UNAVAILABLE`] and names what may pass.
/// `no_mise`: the tool is one mise installs and the worker has none.
pub fn toolchain_refusal(
    tool: &str,
    concrete: &str,
    refused: &crate::toolchain::registry::Unavailable,
    install: Option<&crate::toolchain::registry::Unavailable>,
    measured: bool,
    no_mise: bool,
) -> String {
    let lasting = refused.allows_native() && measured && install.is_none_or(|e| e.allows_native());
    if !lasting {
        let mut line = format!("{TOOLCHAIN_UNAVAILABLE}{refused:?} ({tool} {concrete})");
        if let Some(e) = install.filter(|e| !e.allows_native()) {
            line.push_str(&format!("; install: {e:?}"));
        }
        if refused.allows_native() && !measured {
            line.push_str("; no measured report");
        }
        return line;
    }
    if no_mise {
        return format!(
            "{TOOLCHAIN_UNSERVABLE}{tool} {concrete} is not installed and this worker has no mise; {}",
            crate::toolchain::registry::MISE_INSTALL_HINT
        );
    }
    let mut line = format!("{TOOLCHAIN_UNSERVABLE}{refused:?} ({tool} {concrete})");
    // Lasting: neither the registry nor an installer of the worker serves
    // it. A tool mise installs has its own line above when mise is missing.
    let mise = crate::toolchain::registry::MISE_TOOLS.contains(&tool);
    if let Some(fix) = (!mise)
        .then(|| crate::toolchain::guidance::fix_pinned(tool, concrete, false))
        .flatten()
    {
        line.push_str(&format!("; fix: {fix}"));
    }
    line
}

/// The tools a worker never runs to measure them, reading a version stamp
/// that only running the tool itself refreshes (the Flutter launcher
/// bootstraps its SDK even for `--version`, so its checkout's stamp is read
/// instead). `Unknown` there means the stamp is missing or stale, and it
/// stays so until a person runs the tool: not a probe that may answer next
/// time.
pub const STAMP_MEASURED_TOOLS: &[&str] = &["flutter"];

/// Whether a worker's answer that leaves it out of a task by the frozen
/// toolchain alone lasts: `refusal` is its error, or `None` when it answered
/// with another bundle. Only answers backed by what the worker measured
/// count (a baseline version that differs, a selection that neither an
/// install nor the measured tool serves, another bundle), and only while
/// every tool the bundle asks for has a measurement in `report`: a probe that
/// gave no answer, or a tool the report has no entry for, makes any such
/// answer one that may change. The one exception is a tool of
/// [`STAMP_MEASURED_TOOLS`] under the worker's own [`TOOLCHAIN_UNSERVABLE`]: its
/// `Unknown` does not change without a person, so the worker's verdict stands. Every other
/// refusal (a disagreement on the requirements, a profile or registry that
/// is unavailable, a resolve the worker could not make) may pass.
pub fn toolchain_answer_lasts(
    refusal: Option<&crate::error::ApiError>,
    report: Option<&WorkerCapabilities>,
    bundle: &crate::toolchain::contract::FrozenBundle,
) -> bool {
    let lack = |e: &crate::error::ApiError| {
        e.code == crate::error::ErrorCode::Blocked
            && e.blocked_reason == Some(crate::error::BlockedReason::EnvironmentMismatch)
    };
    let unservable =
        refusal.is_some_and(|e| lack(e) && e.message.starts_with(TOOLCHAIN_UNSERVABLE));
    // Every tool the bundle asks for has an entry, and none of its entries
    // is a probe that gave no answer.
    let measured = report.filter(|r| r.validate()).is_some_and(|r| {
        bundle.frozen.requirements.iter().all(|q| {
            let never_probed = unservable && STAMP_MEASURED_TOOLS.contains(&q.tool.as_str());
            let mut seen = r.tools.iter().filter(|(name, _)| {
                q.tool.as_str() == crate::toolchain::contract::canonical_tool(name)
            });
            let mut any = false;
            seen.all(|(_, seen)| {
                any = true;
                never_probed || !matches!(seen, ToolObservation::Unknown)
            }) && any
        })
    });
    measured
        && refusal.is_none_or(|e| {
            lack(e)
                && (e.message == PROPOSAL_BASELINE_MISMATCH
                    || e.message.starts_with(TOOLCHAIN_UNSERVABLE))
        })
}

/// Whether a worker the placement left out of a task for a capability
/// mismatch is left out for good, as far as its own report and answers tell
/// (spec 5): what only a person changes (its OS or arch, a tool it measured
/// as missing, a toolchain it refused as one no install serves). Not when
/// `older_build` (a protocol feature of an older build: a rolling upgrade
/// brings it), nor for what may pass ([`definitively_missing`] and
/// [`toolchain_answer_lasts`] say which). When the task's native
/// requirements are met, only its answer for the frozen toolchain counts:
/// `answer` is `Some(Some(refusal))`, `Some(None)` for another bundle, and
/// `None` when it gave none (it was silent, or was not asked).
pub fn mismatch_lasts(
    req: &ExecutionRequirements,
    report: Option<&WorkerCapabilities>,
    bundle: Option<&crate::toolchain::contract::FrozenBundle>,
    answer: Option<Option<&crate::error::ApiError>>,
    older_build: bool,
) -> bool {
    if older_build {
        return false;
    }
    if !missing_with_installable(req, report, bundle).is_empty() {
        return definitively_missing(req, report, bundle);
    }
    match (answer, bundle) {
        (Some(refusal), Some(bundle)) => toolchain_answer_lasts(refusal, report, bundle),
        _ => false,
    }
}

/// Whether `report` lacks, for good, something `req` asks for and no install
/// provides: what only the worker's owner changes (its OS, arch or profile,
/// a tool it measured as unavailable, a setup tool or a component its build
/// reports on). Not a missing or invalid report, a feature of its build (an
/// upgrade brings it: a setup tool or component the build does not report
/// on, a skip preset, any feature requirement), a tool whose probe gave no
/// answer or that the report has no entry for, or the Docker engine, a live observation that comes back when the
/// engine answers again.
pub fn definitively_missing(
    req: &ExecutionRequirements,
    report: Option<&WorkerCapabilities>,
    bundle: Option<&crate::toolchain::contract::FrozenBundle>,
) -> bool {
    let Some(r) = report.filter(|r| r.validate() && r.features.contains(FEATURE)) else {
        return false;
    };
    let mut lasting = req.clone();
    lasting.requires.retain(|q| match q {
        // A feature is the Docker engine (a live observation) or one of the
        // worker's build, which an upgrade brings: neither lasts.
        Requirement::Feature(_) | Requirement::SkipPreset(_) => false,
        // Only a tool the worker measured counts: no entry is no answer.
        Requirement::Tool(v) | Requirement::Prepare(v) => {
            !matches!(r.tools.get(v), None | Some(ToolObservation::Unknown))
        }
        // Only a build that reports setup tools (and, for a tool belt
        // installs, installs them) says what it lacks for good.
        Requirement::Setup(v) => {
            r.features.contains(SETUP_TOOLS_FEATURE)
                && (r.features.contains(SETUP_INSTALL_FEATURE)
                    || !crate::toolchain::adapters::cargo_installable(v))
        }
        Requirement::Component(_) => r.features.contains(SETUP_TOOLS_FEATURE),
        Requirement::Os(_) | Requirement::Arch(_) => true,
    });
    !missing_with_installable(&lasting, Some(r), bundle).is_empty()
}

/// Missing reports and unknown probes never satisfy a constrained task.
pub fn missing(req: &ExecutionRequirements, report: Option<&WorkerCapabilities>) -> Vec<String> {
    if let Err(e) = req.validate() {
        return vec![e];
    }
    if req.is_empty() {
        return Vec::new();
    }
    let Some(r) = report.filter(|r| r.validate() && r.features.contains(FEATURE)) else {
        return vec!["worker_capabilities_v1 report unavailable".into()];
    };
    let mut missing = Vec::new();
    if let Some(p) = &req.profile {
        if p != &r.profile {
            missing.push(format!("profile {p} unavailable"));
        }
    }
    for v in &req.requires {
        let available = match v {
            Requirement::Os(v) => v == &r.os,
            Requirement::Arch(v) => v == &r.arch,
            Requirement::Tool(v) | Requirement::Prepare(v) => {
                matches!(r.tools.get(v), Some(ToolObservation::Available { .. }))
            }
            Requirement::Feature(v) => r.features.contains(v),
            Requirement::Setup(v) => {
                r.features.contains(SETUP_TOOLS_FEATURE)
                    && (r.path_tools.contains(v) || installs_setup(r, v))
            }
            Requirement::Component(v) => {
                r.features.contains(SETUP_TOOLS_FEATURE)
                    && r.rustup.iter().any(|t| t.components.contains(v))
            }
            Requirement::SkipPreset(_) => r.features.contains(PREPARE_SKIP_FEATURE),
        };
        if !available {
            missing.push(unmet_line(v));
        }
    }
    missing
}

/// Whether the worker installs the setup tool `name` it does not have
/// (spec 22.1). Only with a rust the job sets up: see
/// [`missing_with_installable`].
pub fn installs_setup(r: &WorkerCapabilities, name: &str) -> bool {
    r.features.contains(SETUP_INSTALL_FEATURE)
        && crate::toolchain::adapters::cargo_installable(name)
}
/// Eligibility is distinct from a native observation. Call only after validating
/// the complete bundle against this worker's trusted registry.
pub fn missing_with_installable(
    req: &ExecutionRequirements,
    report: Option<&WorkerCapabilities>,
    bundle: Option<&crate::toolchain::contract::FrozenBundle>,
) -> Vec<String> {
    let mut native = req.clone();
    if let Some(bundle) = bundle {
        let selected = |tool: &str| {
            bundle
                .frozen
                .selections
                .iter()
                .any(|s| s.tool.as_str() == tool)
        };
        native.requires.retain(|r| match r {
            Requirement::Tool(name) => !selected(crate::toolchain::contract::canonical_tool(name)),
            Requirement::Prepare(name) => !prepare_served(name, Some(bundle)),
            _ => true,
        });
    }
    let mut unmet = missing(&native, report);
    // belt installs a setup tool with the rust the job sets up: without a
    // rust selection only a worker with the tool on its PATH serves it.
    let sets_up_rust = bundle.is_some_and(|b| {
        b.frozen
            .selections
            .iter()
            .any(|s| s.tool.as_str() == "rust")
    });
    // With rust, the install needs a real cargo (spec 22.1): the rust belt
    // installs, or a rustup toolchain of the selected version. A native rust
    // of another kind leaves the worker out, as the attempt would refuse.
    let has_cargo = bundle.is_some_and(|b| {
        let rust = b
            .frozen
            .selections
            .iter()
            .find(|s| s.tool.as_str() == "rust");
        match (rust, report) {
            (Some(rust), Some(report)) => {
                crate::toolchain::contract::native_tool(&b.frozen, &rust.tool, report).is_none()
                    || crate::toolchain::contract::setup_cargo_bin(&b.frozen, report, None)
                        .is_some()
            }
            _ => false,
        }
    });
    if let (false, Some(report)) = (sets_up_rust && has_cargo, report) {
        for r in &native.requires {
            if let Requirement::Setup(name) = r {
                let line = unmet_line(r);
                if !report.path_tools.contains(name) && !unmet.contains(&line) {
                    unmet.push(line);
                }
            }
        }
    }
    // A component is one of the toolchain the job runs: with a frozen rust
    // version, only the detected toolchain of that version meets it (a
    // toolchain belt installs has the minimal profile).
    let rust = bundle.and_then(|b| {
        b.frozen
            .selections
            .iter()
            .find(|s| s.tool.as_str() == "rust")
    });
    if let (Some(rust), Some(report)) = (rust, report) {
        let version = rust.concrete.to_string();
        for r in &native.requires {
            let Requirement::Component(name) = r else {
                continue;
            };
            let line = unmet_line(r);
            let served = report
                .rustup
                .iter()
                .any(|t| t.version == version && t.components.contains(name));
            if !served && !unmet.contains(&line) {
                unmet.push(line);
            }
        }
    }
    unmet
}

/// Whether `bundle` serves the preparation tool `name`: it selects that
/// tool's toolchain, which the worker activates before preparing. The one
/// rule of the submit's check, the owner's and placement (spec 22.1).
pub fn prepare_served(
    name: &str,
    bundle: Option<&crate::toolchain::contract::FrozenBundle>,
) -> bool {
    bundle.is_some_and(|b| {
        b.frozen
            .selections
            .iter()
            .any(|s| s.tool.as_str() == prepare_toolchain(name))
    })
}

/// The toolchain whose activation serves a tool preparation runs: npm ships
/// with node.
pub fn prepare_toolchain(name: &str) -> &str {
    match name {
        "npm" => "node",
        other => crate::toolchain::contract::canonical_tool(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn report() -> WorkerCapabilities {
        WorkerCapabilities {
            disk_free_bytes: None,
            resource_budget: None,
            cpu_cores: None,
            memory_bytes: None,
            schema_version: 1,
            os: "macos".into(),
            arch: "aarch64".into(),
            profile: "default".into(),
            profile_digest: Digest::of_bytes(b"definition"),
            execution_uid: 1,
            protocol_versions: vec![1],
            profile_fingerprint: Digest::of_bytes(b"p"),
            tools: BTreeMap::new(),
            features: [FEATURE.into()].into(),
            rustup: Vec::new(),
            installs: Vec::new(),
            path_tools: Vec::new(),
        }
    }
    /// The tools preparation runs are added once each, beside what was
    /// configured, and only a worker that reports them meets them.
    #[test]
    fn prepare_tools_are_added_as_native_requirements() {
        let base = ExecutionRequirements::parse(None, &["node".into()]).unwrap();
        let tools = ["node".to_string(), "npm".to_string(), "npm".to_string()];
        let req = base.with_prepare(&tools).unwrap();
        assert_eq!(
            req.requires,
            [
                Requirement::Tool("node".into()),
                Requirement::Prepare("node".into()),
                Requirement::Prepare("npm".into()),
            ]
        );
        assert_eq!(
            missing(&req, Some(&report())),
            [
                "Tool(\"node\") unavailable",
                "Prepare(\"node\") unavailable",
                "Prepare(\"npm\") unavailable",
            ]
        );
        let many: Vec<String> = (0..33).map(|_| "node".to_string()).collect();
        assert!(ExecutionRequirements::default().with_prepare(&many).is_ok());
        let unknown = ["magic".to_string()];
        assert!(ExecutionRequirements::default()
            .with_prepare(&unknown)
            .is_err());
        // A task that skips a preset requires nothing of its tools, only a
        // worker that skips; the requirement is never written by a user.
        let skips = ExecutionRequirements {
            profile: None,
            requires: vec![Requirement::SkipPreset("npm".into())],
        };
        assert_eq!(skips.skipped_presets(), ["npm"]);
        let mut skipper = report();
        assert!(missing(&skips, Some(&skipper))[0].contains(PREPARE_SKIP_FEATURE));
        skipper.features.insert(PREPARE_SKIP_FEATURE.into());
        assert!(missing(&skips, Some(&skipper)).is_empty());
        assert!(!Requirement::SkipPreset("yarn".into()).validate());
        assert!(Requirement::parse("skip_preset:npm").is_err());
    }
    /// A report's detected rustup toolchains are bounded and well formed
    /// (spec 22.1); each rule refuses alone.
    #[test]
    fn detected_rustup_toolchains_are_validated() {
        let one = |name: &str, version: &str, bin: &str| DetectedRustup {
            name: name.into(),
            version: version.into(),
            bin: bin.into(),
            rustc: Digest::of_bytes(b"rustc"),
            cargo: Digest::of_bytes(b"cargo"),
            components: Vec::new(),
        };
        let with = |rustup: Vec<DetectedRustup>| WorkerCapabilities { rustup, ..report() };
        let good = one("1.89.0-aarch64-apple-darwin", "1.89.0", "/r/bin");
        assert!(with(vec![good.clone()]).validate());
        assert!(with(vec![good.clone(); MAX_DETECTED_RUSTUP]).validate());
        assert!(!with(vec![good.clone(); MAX_DETECTED_RUSTUP + 1]).validate());
        assert!(!with(vec![one("1.89.0", "not a version", "/r/bin")]).validate());
        assert!(!with(vec![one("", "1.89.0", "/r/bin")]).validate());
        assert!(with(vec![one(&"a".repeat(128), "1.89.0", "/r/bin")]).validate());
        assert!(!with(vec![one(&"a".repeat(129), "1.89.0", "/r/bin")]).validate());
        assert!(!with(vec![one("1.89.0/x", "1.89.0", "/r/bin")]).validate());
        assert!(!with(vec![one("1.89.0", "1.89.0", "r/bin")]).validate());
        // A bad entry after a good one still refuses the report.
        assert!(!with(vec![good, one("", "1.89.0", "/r/bin")]).validate());
    }
    #[test]
    fn detected_installs_are_validated() {
        let one = |tool: &str, source: &str, version: &str, bin: &str| DetectedInstall {
            tool: tool.into(),
            version: version.into(),
            source: source.into(),
            bin: bin.into(),
            identity: Digest::of_bytes(b"node"),
        };
        let with = |installs: Vec<DetectedInstall>| WorkerCapabilities {
            installs,
            ..report()
        };
        let good = one("node", "nodenv", "20.11.1", "/n/bin");
        assert!(with(vec![good.clone()]).validate());
        assert!(with(vec![good.clone(); MAX_DETECTED_INSTALLS]).validate());
        assert!(!with(vec![good.clone(); MAX_DETECTED_INSTALLS + 1]).validate());
        for (source, _) in DETECTED_SOURCES.iter().zip(0..) {
            assert!(with(vec![one("node", source, "20.11.1", "/n/bin")]).validate());
        }
        for (tool, _, _) in DETECTED_TOOLS {
            assert!(with(vec![one(tool, "mise", "1.2.3", "/n/bin")]).validate());
        }
        assert!(!with(vec![one("rustc", "mise", "20.11.1", "/n/bin")]).validate());
        assert!(!with(vec![one("node", "asdf", "20.11.1", "/n/bin")]).validate());
        assert!(!with(vec![one("node", "nodenv", "not a version", "/n/bin")]).validate());
        assert!(!with(vec![one("node", "nodenv", "20.11.1", "n/bin")]).validate());
        // A bad entry after a good one still refuses the report.
        assert!(!with(vec![good, one("node", "asdf", "20.11.1", "/n/bin")]).validate());
    }
    #[test]
    fn eligible_selected_tool_is_distinct_from_its_native_unavailable_observation() {
        use crate::toolchain::{contract::FrozenBundle, versions::*};
        let report = report();
        let before = report.clone();
        let required = ExecutionRequirements::parse(None, &["node".into()]).unwrap();
        assert!(!missing(&required, Some(&report)).is_empty());
        let scope = Scope::project("");
        let frozen = FrozenToolchains::freeze(
            Digest::of_bytes(b"source"),
            Digest::of_bytes(b"capture"),
            scope.clone(),
            &[Declaration {
                tool: ToolId::parse("node").unwrap(),
                constraint: Constraint::parse("20.0.0").unwrap(),
                scope,
                location: Location {
                    path: ".node-version".into(),
                    first_line: 1,
                    last_line: 1,
                },
            }],
            &[],
            &BTreeMap::new(),
            MatchPolicy::Exact,
        )
        .unwrap();
        let selected = FrozenBundle::seal_exact(frozen).unwrap();
        selected.validate(&selected.frozen.source_manifest).unwrap();
        assert!(missing_with_installable(&required, Some(&report), Some(&selected)).is_empty());
        // Preparation runs with the activated toolchain (spec 22.1): the
        // selected node serves node and npm for it too.
        let node_npm = ["node".to_string(), "npm".to_string()];
        let prepares = ExecutionRequirements::default()
            .with_prepare(&node_npm)
            .unwrap();
        assert!(missing_with_installable(&prepares, Some(&report), Some(&selected)).is_empty());
        assert_eq!(
            missing_with_installable(&prepares, Some(&report), None),
            [
                "Prepare(\"node\") unavailable",
                "Prepare(\"npm\") unavailable"
            ],
        );
        assert_eq!(
            missing_with_installable(&required, Some(&report), None),
            vec!["Tool(\"node\") unavailable"],
            "without a verified installable bundle, unavailable native node remains required",
        );
        let constrained = ExecutionRequirements::parse(
            Some("other".into()),
            &[
                "node".into(),
                "os:linux".into(),
                "arch:x86_64".into(),
                "feature:blob_resume".into(),
            ],
        )
        .unwrap();
        assert_eq!(
            missing_with_installable(&constrained, Some(&report), Some(&selected)),
            vec![
                "profile other unavailable",
                "Os(\"linux\") unavailable",
                "Arch(\"x86_64\") unavailable",
                "Feature(\"blob_resume\") unavailable",
            ],
            "installable node never waives profile, OS, architecture or feature constraints",
        );
        assert_eq!(report, before);
        assert!(!missing(&required, Some(&report)).is_empty());
    }

    #[test]
    fn grammar_is_strict_and_aliases_are_canonical() {
        for v in [
            "macos",
            "linux",
            "windows",
            "os:macos",
            "arm64",
            "aarch64",
            "x86_64",
            "amd64",
            "arch:amd64",
            "node",
            "tool:node",
            "feature:worker_capabilities_v1",
        ] {
            assert!(Requirement::parse(v).unwrap().validate());
        }
        for v in [
            "darwin",
            "os:darwin",
            "arch:i386",
            "label:node",
            "tool:nope",
            "feature:magic",
            "",
            "node:22",
        ] {
            assert!(Requirement::parse(v).is_err(), "{v}");
        }
        assert_eq!(Requirement::parse("arm64"), Requirement::parse("aarch64"));
        let req = ExecutionRequirements::parse(
            Some("node22".into()),
            &["arm64".into(), "arch:aarch64".into()],
        )
        .unwrap();
        assert_eq!(req.requires.len(), 1);
        assert!(ExecutionRequirements::parse(Some("../bad".into()), &[]).is_err());
        assert!(ExecutionRequirements::parse(None, &["unknown-tool".into()]).is_err());
        assert!(!valid_name(""));
        assert!(!valid_name(&"x".repeat(65)));
        assert!(valid_name(&"x".repeat(64)));
        assert!(valid_version(&"2".repeat(192)));
        assert!(valid_name("a_B-9"));
        for v in [
            Requirement::Os("alien".into()),
            Requirement::Arch("arm64".into()),
            Requirement::Tool("magic".into()),
            Requirement::Feature("magic".into()),
        ] {
            assert!(!v.validate());
            assert!(ExecutionRequirements {
                profile: None,
                requires: vec![v]
            }
            .validate()
            .is_err());
        }
        assert!(ExecutionRequirements {
            profile: None,
            requires: vec![Requirement::Tool("node".into()); 33]
        }
        .validate()
        .is_err());
        assert!(ExecutionRequirements {
            profile: None,
            requires: vec![Requirement::Tool("node".into()); 32]
        }
        .validate()
        .is_ok());
        assert!(!ExecutionRequirements {
            profile: Some("default".into()),
            requires: vec![]
        }
        .is_empty());
        assert!(ExecutionRequirements::default().is_empty());
        assert!(!req.is_empty());
        assert!(!ExecutionRequirements {
            profile: None,
            requires: vec![Requirement::Tool("node".into())]
        }
        .is_empty());
    }
    #[test]
    fn compatibility_never_infers_a_tool_from_a_label_or_unknown() {
        let mut r = report();
        assert!(r.validate());
        let mut full = report();
        full.tools = TOOLS
            .iter()
            .map(|v| (v.to_string(), ToolObservation::Unknown))
            .collect();
        full.features = FEATURES.iter().map(|v| v.to_string()).collect();
        assert!(full.validate());

        assert!(missing(&ExecutionRequirements::default(), None).is_empty());
        let req = ExecutionRequirements::parse(
            Some("node22".into()),
            &[
                "node".into(),
                "linux".into(),
                "amd64".into(),
                format!("feature:{FEATURE}"),
            ],
        )
        .unwrap();
        assert_eq!(
            missing(&req, None),
            vec!["worker_capabilities_v1 report unavailable"]
        );
        assert_eq!(missing(&req, Some(&r)).len(), 4);
        r.profile = "node22".into();
        r.os = "linux".into();
        r.arch = "x86_64".into();
        for status in [ToolObservation::Unknown, ToolObservation::Unavailable] {
            r.tools.insert("node".into(), status);
            assert_eq!(missing(&req, Some(&r)).len(), 1);
        }
        r.tools.insert(
            "node".into(),
            ToolObservation::Available {
                version: "v22.1.0".into(),
                identity: Digest::of_bytes(b"22"),
            },
        );
        assert!(missing(&req, Some(&r)).is_empty());
        r.features.clear();
        assert_eq!(
            missing(&req, Some(&r)),
            vec!["worker_capabilities_v1 report unavailable"]
        );
        let mut malformed = report();
        malformed.schema_version = 2;
        let only_profile = ExecutionRequirements::parse(Some("default".into()), &[]).unwrap();
        assert_eq!(
            missing(&only_profile, Some(&malformed)),
            vec!["worker_capabilities_v1 report unavailable"]
        );
        assert!(!missing(
            &ExecutionRequirements {
                profile: Some("?".into()),
                requires: vec![]
            },
            None
        )
        .is_empty());
        let feature_req =
            ExecutionRequirements::parse(None, &["feature:blob_resume".into()]).unwrap();
        assert_eq!(missing(&feature_req, Some(&report())).len(), 1);
        let no_profile = ExecutionRequirements::parse(None, &["macos".into()]).unwrap();
        assert!(missing(&no_profile, Some(&report())).is_empty());
    }
    #[test]
    fn malformed_public_reports_fail_closed_and_versions_are_bounded() {
        let mut r = report();
        r.features = (0..=FEATURES.len())
            .map(|i| format!("invalid_{i}"))
            .collect();
        assert!(!r.validate());
        r = report();
        r.features.insert("magic".into());
        assert!(!r.validate());
        r = report();
        r.features = ["magic".into()].into();
        assert!(!r.validate());
        r = report();
        r.protocol_versions = vec![2];
        assert!(!r.validate());
        r = report();
        r.schema_version = 2;
        assert!(!r.validate());
        r = report();
        r.os = "alien".into();
        assert!(!r.validate());
        r = report();
        r.arch = "arm64".into();
        assert!(!r.validate());
        r = report();
        r.profile.clear();
        assert!(!r.validate());
        r = report();
        r.tools.insert("magic".into(), ToolObservation::Unknown);
        assert!(!r.validate());
        r = report();
        r.tools.insert(
            "node".into(),
            ToolObservation::Available {
                version: "bad\n22".into(),
                identity: Digest::of_bytes(b"22"),
            },
        );
        assert!(!r.validate());
        for v in [
            "",
            "garbage",
            "\u{1b}22",
            "22.0.0-/private/path",
            "22.0.0 with space",
            &"2".repeat(193),
        ] {
            assert!(!valid_version(v));
        }
        assert!(valid_version("22.0.0-prerelease+build22"));
        r = report();
        r.tools = (0..14)
            .map(|n| (n.to_string(), ToolObservation::Unknown))
            .collect();
        assert!(!r.validate());
    }
    #[test]
    fn durable_roundtrip_defaults_and_normalized_serialization() {
        let req =
            ExecutionRequirements::parse(Some("test".into()), &["arm64".into(), "node".into()])
                .unwrap();
        assert_eq!(
            req,
            serde_json::from_str(&serde_json::to_string(&req).unwrap()).unwrap()
        );
        assert_eq!(
            ExecutionRequirements::default(),
            serde_json::from_str("{}").unwrap()
        );
        assert!(serde_json::from_str::<ExecutionRequirements>("{\"labels\":[]}").is_err());
    }
    fn rust_at(version: &str, components: &[&str]) -> DetectedRustup {
        DetectedRustup {
            name: format!("{version}-aarch64-apple-darwin"),
            version: version.into(),
            bin: format!("/r/{version}/bin").into(),
            rustc: Digest::of_bytes(b"rustc"),
            cargo: Digest::of_bytes(b"cargo"),
            components: components.iter().map(|c| c.to_string()).collect(),
        }
    }
    fn setup_report(path_tools: &[&str], rustup: Vec<DetectedRustup>) -> WorkerCapabilities {
        let mut r = report();
        r.features.insert(SETUP_TOOLS_FEATURE.into());
        r.path_tools = path_tools.iter().map(|t| t.to_string()).collect();
        r.rustup = rustup;
        r
    }
    fn setup_req(requires: Vec<Requirement>) -> ExecutionRequirements {
        ExecutionRequirements {
            profile: None,
            requires,
        }
    }

    /// run5: the coverage job needs cargo-llvm-cov and llvm-tools. A worker
    /// without them is no candidate and is told how to get each; one with
    /// them is; a report without the feature never meets them.
    #[test]
    fn setup_tools_and_components_are_met_only_by_a_worker_that_has_them() {
        let req = setup_req(vec![
            Requirement::Setup("cargo-llvm-cov".into()),
            Requirement::Component("llvm-tools".into()),
        ]);
        let mini = setup_report(
            &["cargo-schemata"],
            vec![rust_at("1.100.0", &["cargo", "rustc"])],
        );
        let unmet = missing(&req, Some(&mini));
        assert_eq!(unmet.len(), 2, "{unmet:?}");
        assert!(
            unmet[0].contains("cargo install --locked cargo-llvm-cov"),
            "{unmet:?}"
        );
        assert!(
            unmet[1].contains("rustup component add llvm-tools"),
            "{unmet:?}"
        );
        let studio = setup_report(
            &["cargo-llvm-cov"],
            vec![rust_at("1.100.0", &["cargo", "llvm-tools"])],
        );
        assert!(missing(&req, Some(&studio)).is_empty());
        let mut old = studio.clone();
        old.features.remove(SETUP_TOOLS_FEATURE);
        assert_eq!(missing(&req, Some(&old)).len(), 2);
    }

    /// I-b: a worker that installs cargo tools serves a missing `cargo-*`
    /// tool when the job sets up rust; one that cannot install it (no
    /// feature, no rust in the job, not a cargo tool) is excluded.
    #[test]
    fn a_worker_that_installs_cargo_tools_serves_a_missing_one_only_with_rust() {
        use crate::toolchain::{contract::FrozenBundle, versions::*};
        let scope = Scope::project("");
        let frozen = FrozenToolchains::freeze(
            Digest::of_bytes(b"source"),
            Digest::of_bytes(b"capture"),
            scope.clone(),
            &[Declaration {
                tool: ToolId::parse("rust").unwrap(),
                constraint: Constraint::parse("1.92.0").unwrap(),
                scope,
                location: Location {
                    path: "rust-toolchain".into(),
                    first_line: 1,
                    last_line: 1,
                },
            }],
            &[],
            &BTreeMap::new(),
            MatchPolicy::Exact,
        )
        .unwrap();
        let rust = FrozenBundle::seal_exact(frozen).unwrap();
        let req = setup_req(vec![Requirement::Setup("cargo-llvm-cov".into())]);
        let mut installer = setup_report(&[], vec![]);
        installer.features.insert(SETUP_INSTALL_FEATURE.into());
        assert!(installer.validate());
        assert!(missing_with_installable(&req, Some(&installer), Some(&rust)).is_empty());
        // No rust in the job: nothing to install it with.
        assert_eq!(
            missing_with_installable(&req, Some(&installer), None),
            vec![unmet_line(&req.requires[0])]
        );
        // A worker without cargo installs: excluded.
        let plain = setup_report(&[], vec![]);
        assert_eq!(
            missing_with_installable(&req, Some(&plain), Some(&rust)),
            vec![unmet_line(&req.requires[0])]
        );
        // H2: a rust of the selected version only on the profile PATH has
        // no cargo belt can prove real (a rustup proxy): excluded, as the
        // attempt would refuse. A rustup toolchain of that version serves.
        let mut on_path = installer.clone();
        on_path.tools.insert(
            "rustc".into(),
            ToolObservation::Available {
                version: "1.92.0".into(),
                identity: Digest::of_bytes(b"rustc"),
            },
        );
        assert_eq!(
            missing_with_installable(&req, Some(&on_path), Some(&rust)),
            vec![unmet_line(&req.requires[0])]
        );
        on_path.rustup = vec![rust_at("1.92.0", &["cargo", "rustc"])];
        assert!(missing_with_installable(&req, Some(&on_path), Some(&rust)).is_empty());
        // A tool on the PATH serves without rust.
        let holder = setup_report(&["cargo-llvm-cov"], vec![]);
        assert!(missing_with_installable(&req, Some(&holder), None).is_empty());
        // The cargo: the installed rust's, else the rustup one of the version.
        let bin = std::path::Path::new("/installed/bin");
        assert_eq!(
            crate::toolchain::contract::setup_cargo_bin(&rust.frozen, &installer, Some(bin)),
            Some(bin.to_path_buf())
        );
        assert_eq!(
            crate::toolchain::contract::setup_cargo_bin(&rust.frozen, &installer, None),
            None
        );
        let none = FrozenToolchains::freeze(
            Digest::of_bytes(b"source"),
            Digest::of_bytes(b"capture"),
            Scope::project(""),
            &[],
            &[],
            &BTreeMap::new(),
            MatchPolicy::Exact,
        )
        .unwrap();
        assert_eq!(
            crate::toolchain::contract::setup_cargo_bin(&none, &on_path, None),
            None
        );
        // The lines say what belt can install.
        assert!(unmet_line(&req.requires[0]).contains(SETUP_INSTALL_FEATURE));
        assert!(unmet_line(&Requirement::Setup("protoc".into()))
            .contains("belt installs only `cargo-*` tools"));
        // Not a cargo tool: only the PATH serves it.
        let protoc = setup_req(vec![Requirement::Setup("protoc".into())]);
        assert_eq!(
            missing_with_installable(&protoc, Some(&installer), Some(&rust)).len(),
            1
        );
    }

    /// A refusal of the frozen toolchain lasts only when the worker measured
    /// what it refused for, and every tool the bundle asks for was measured.
    #[test]
    fn only_a_measured_toolchain_answer_lasts() {
        use crate::error::{ApiError, BlockedReason};
        use crate::toolchain::versions::*;
        let scope = Scope::project("");
        let bundle = crate::toolchain::contract::FrozenBundle::seal_exact(
            FrozenToolchains::freeze(
                Digest::of_bytes(b"source"),
                Digest::of_bytes(b"parent"),
                scope.clone(),
                &[Declaration {
                    tool: ToolId::parse("node").unwrap(),
                    constraint: Constraint::parse("21.0.0").unwrap(),
                    scope,
                    location: Location {
                        path: ".node-version".into(),
                        first_line: 1,
                        last_line: 1,
                    },
                }],
                &[],
                &Default::default(),
                MatchPolicy::Exact,
            )
            .unwrap(),
        )
        .unwrap();
        let refused =
            |message: &str| ApiError::blocked(BlockedReason::EnvironmentMismatch, message);
        let mut measured = report();
        measured.tools.insert(
            "node".into(),
            ToolObservation::Available {
                version: "20.0.0".into(),
                identity: Digest::of_bytes(b"node"),
            },
        );
        let lasts = |e: Option<&ApiError>, r: Option<&WorkerCapabilities>| {
            toolchain_answer_lasts(e, r, &bundle)
        };
        assert!(lasts(
            Some(&refused(PROPOSAL_BASELINE_MISMATCH)),
            Some(&measured)
        ));
        let unavailable = format!("{TOOLCHAIN_UNSERVABLE}NotInInventory (node 21.0.0)");
        assert!(lasts(Some(&refused(&unavailable)), Some(&measured)));
        // The right message under another code or reason is not the lack.
        assert!(!lasts(
            Some(&ApiError::blocked(
                BlockedReason::SecretUnavailable,
                PROPOSAL_BASELINE_MISMATCH
            )),
            Some(&measured)
        ));
        // What may pass, or what an older build said for any reason.
        let passing = format!("{TOOLCHAIN_UNAVAILABLE}ResolveRequired (node 21.0.0)");
        assert!(!lasts(Some(&refused(&passing)), Some(&measured)));
        // Another bundle, from a measured report.
        assert!(lasts(None, Some(&measured)));
        assert!(!lasts(None, None));
        // Not backed by a measurement, or not a lack at all.
        assert!(!lasts(
            Some(&refused(PROPOSAL_BASELINE_UNKNOWN)),
            Some(&measured)
        ));
        assert!(!lasts(
            Some(&refused(PROPOSAL_REQUIREMENTS_MISMATCH)),
            Some(&measured)
        ));
        assert!(!lasts(
            Some(&ApiError::new(
                crate::error::ErrorCode::InvalidInput,
                "proposal profile unavailable"
            )),
            Some(&measured)
        ));
        // node's probe gave no answer: whatever the worker said may change.
        let mut unknown = measured.clone();
        unknown
            .tools
            .insert("node".into(), ToolObservation::Unknown);
        assert!(!lasts(Some(&refused(&unavailable)), Some(&unknown)));
        assert!(!lasts(None, Some(&unknown)));
        // No entry for node at all: not measured either.
        let mut absent = measured.clone();
        absent.tools.remove("node");
        assert!(!lasts(Some(&refused(&unavailable)), Some(&absent)));
        assert!(!lasts(None, Some(&absent)));
    }

    fn bundle_of(tools: &[(&str, &str)]) -> crate::toolchain::contract::FrozenBundle {
        use crate::toolchain::versions::*;
        let scope = Scope::project("");
        let declarations: Vec<Declaration> = tools
            .iter()
            .map(|(tool, version)| Declaration {
                tool: ToolId::parse(tool).unwrap(),
                constraint: Constraint::parse(version).unwrap(),
                scope: scope.clone(),
                location: Location {
                    path: "ci.yml".into(),
                    first_line: 1,
                    last_line: 1,
                },
            })
            .collect();
        crate::toolchain::contract::FrozenBundle::seal_exact(
            FrozenToolchains::freeze(
                Digest::of_bytes(b"source"),
                Digest::of_bytes(b"parent"),
                scope,
                &declarations,
                &[],
                &Default::default(),
                MatchPolicy::Exact,
            )
            .unwrap(),
        )
        .unwrap()
    }

    fn available(version: &str) -> ToolObservation {
        ToolObservation::Available {
            version: version.into(),
            identity: Digest::of_bytes(version.as_bytes()),
        }
    }

    /// A tool measured only from a stamp it refreshes itself stays `Unknown`
    /// until a person runs it: under the worker's own "cannot be served"
    /// that answer lasts. Any other
    /// answer, or a probe that may answer next time, still may pass.
    #[test]
    fn an_unservable_toolchain_lasts_over_a_tool_that_is_never_probed() {
        use crate::error::{ApiError, BlockedReason};
        assert_eq!(STAMP_MEASURED_TOOLS, ["flutter"]);
        let bundle = bundle_of(&[("flutter", "3.0.0"), ("node", "21.0.0")]);
        let refused =
            |message: &str| ApiError::blocked(BlockedReason::EnvironmentMismatch, message);
        let unservable = refused(&format!(
            "{TOOLCHAIN_UNSERVABLE}Unconfigured (flutter 3.0.0); fix: install flutter"
        ));
        let mut r = report();
        r.tools.insert("flutter".into(), ToolObservation::Unknown);
        r.tools.insert("node".into(), available("20.0.0"));
        assert!(toolchain_answer_lasts(Some(&unservable), Some(&r), &bundle));
        // The same message under another reason is not the worker's lack.
        let secret = ApiError::blocked(BlockedReason::SecretUnavailable, &unservable.message);
        assert!(!toolchain_answer_lasts(Some(&secret), Some(&r), &bundle));
        // Another bundle, or a baseline that differs, says nothing measured
        // of flutter.
        assert!(!toolchain_answer_lasts(None, Some(&r), &bundle));
        assert!(!toolchain_answer_lasts(
            Some(&refused(PROPOSAL_BASELINE_MISMATCH)),
            Some(&r),
            &bundle
        ));
        // What may pass, even for a tool measured only from its stamp.
        let passing = refused(&format!("{TOOLCHAIN_UNAVAILABLE}ResolveRequired (flutter)"));
        assert!(!toolchain_answer_lasts(Some(&passing), Some(&r), &bundle));
        // node's probe gave no answer: that one may answer next time.
        let mut silent = r.clone();
        silent.tools.insert("node".into(), ToolObservation::Unknown);
        assert!(!toolchain_answer_lasts(
            Some(&unservable),
            Some(&silent),
            &bundle
        ));
        // flutter has no entry at all: not measured.
        let mut absent = r.clone();
        absent.tools.remove("flutter");
        assert!(!toolchain_answer_lasts(
            Some(&unservable),
            Some(&absent),
            &bundle
        ));
    }

    /// The three ways a worker was seen to be left out of a task, each for
    /// good: a refused toolchain behind tools the bundle serves, a
    /// preparation tool it measured as missing, and the refusal alone. What
    /// a person does not have to fix still waits.
    #[test]
    fn a_mismatch_lasts_only_for_what_a_person_has_to_fix() {
        use crate::error::{ApiError, BlockedReason};
        let bundle = bundle_of(&[("flutter", "3.0.0"), ("node", "21.0.0")]);
        let unservable = ApiError::blocked(
            BlockedReason::EnvironmentMismatch,
            format!("{TOOLCHAIN_UNSERVABLE}Unconfigured (flutter 3.0.0)"),
        );
        let prepare = |tools: &[&str]| ExecutionRequirements {
            profile: None,
            requires: tools
                .iter()
                .map(|t| Requirement::Prepare(t.to_string()))
                .collect(),
        };
        // Has dart, not node or npm (the bundle activates node): only the
        // toolchain answer counts, and it lasts.
        let mut holder = report();
        holder
            .tools
            .insert("flutter".into(), ToolObservation::Unknown);
        holder.tools.insert("dart".into(), available("3.0.0"));
        holder
            .tools
            .insert("node".into(), ToolObservation::Unavailable);
        holder
            .tools
            .insert("npm".into(), ToolObservation::Unavailable);
        let req = prepare(&["dart", "node", "npm"]);
        let lasts = |r: &WorkerCapabilities, answer, older| {
            mismatch_lasts(&req, Some(r), Some(&bundle), answer, older)
        };
        assert!(lasts(&holder, Some(Some(&unservable)), false));
        // Not answered for the bundle, or a build that lacks a protocol
        // feature: may pass.
        assert!(!lasts(&holder, None, false));
        assert!(!lasts(&holder, Some(Some(&unservable)), true));
        // Without a bundle there is no toolchain answer to go by.
        assert!(!mismatch_lasts(
            &prepare(&["dart"]),
            Some(&holder),
            None,
            Some(Some(&unservable)),
            false
        ));
        // Measured without dart: lacks it for good, whatever it answered.
        let mut bare = holder.clone();
        bare.tools
            .insert("dart".into(), ToolObservation::Unavailable);
        assert!(lasts(&bare, None, false));
        // A dart whose probe gave no answer may answer next time.
        let mut silent = holder.clone();
        silent.tools.insert("dart".into(), ToolObservation::Unknown);
        assert!(!lasts(&silent, None, false));
        assert!(!lasts(&silent, Some(Some(&unservable)), false));
    }

    /// Only a refusal no install can satisfy, with the install refused for
    /// such a reason too and a measured report, is marked as lasting.
    #[test]
    fn only_a_permanent_toolchain_refusal_is_marked_lasting() {
        use crate::toolchain::registry::Unavailable;
        let all = [
            Unavailable::Unconfigured,
            Unavailable::Unsupported,
            Unavailable::ManualRequired("xcode"),
            Unavailable::NotInInventory,
            Unavailable::ResolveRequired,
            Unavailable::BaselineCheckRequired,
            Unavailable::Invalid("probe_root"),
        ];
        let lasting = |line: &str| {
            line.starts_with(TOOLCHAIN_UNSERVABLE) && !line.starts_with(TOOLCHAIN_UNAVAILABLE)
        };
        for refused in &all {
            let permanent = refused.allows_native();
            // The install was not tried (the refusal does not allow it).
            let line = toolchain_refusal("node", "21.0.0", refused, None, true, false);
            assert_eq!(lasting(&line), permanent, "{line}");
            for install in &all {
                let line = toolchain_refusal("node", "21.0.0", refused, Some(install), true, false);
                assert_eq!(
                    lasting(&line),
                    permanent && install.allows_native(),
                    "{line}"
                );
                if permanent && !install.allows_native() {
                    // The install's own reason is said, not swallowed.
                    assert!(line.ends_with(&format!("; install: {install:?}")), "{line}");
                }
                // No measured report to look for the worker's own tool in.
                let line =
                    toolchain_refusal("node", "21.0.0", refused, Some(install), false, false);
                assert!(!lasting(&line), "{line}");
            }
        }
        assert_eq!(
            toolchain_refusal(
                "node",
                "21.0.0",
                &Unavailable::NotInInventory,
                Some(&Unavailable::Unsupported),
                true,
                false
            ),
            "toolchain cannot be served: NotInInventory (node 21.0.0)"
        );
        assert_eq!(
            toolchain_refusal(
                "node",
                "21.0.0",
                &Unavailable::NotInInventory,
                Some(&Unavailable::Invalid("probe_root")),
                true,
                false
            ),
            "toolchain unavailable: NotInInventory (node 21.0.0); install: Invalid(\"probe_root\")"
        );
        assert!(toolchain_refusal(
            "node",
            "21.0.0",
            &Unavailable::NotInInventory,
            Some(&Unavailable::Unsupported),
            true,
            true
        )
        .starts_with("toolchain cannot be served: node 21.0.0 is not installed and this worker has no mise; "));
    }

    /// What only the worker's build lacks is brought by an upgrade: the
    /// task waits. A build that reports on it says what lasts.
    #[test]
    fn a_lack_of_the_workers_build_is_not_definitive() {
        let req = |q: Requirement| ExecutionRequirements {
            profile: None,
            requires: vec![q],
        };
        let mut old = report();
        for f in [
            SETUP_TOOLS_FEATURE,
            SETUP_INSTALL_FEATURE,
            PREPARE_SKIP_FEATURE,
        ] {
            old.features.remove(f);
        }
        let build = [
            Requirement::Feature("some_feature_v1".into()),
            Requirement::Feature(ORIGIN_BASE_FEATURE.into()),
            Requirement::SkipPreset("node".into()),
            Requirement::Setup("cargo-nextest".into()),
            Requirement::Setup("protoc".into()),
            Requirement::Component("clippy".into()),
        ];
        for q in &build {
            let q = req(q.clone());
            assert!(!missing(&q, Some(&old)).is_empty(), "{q:?}");
            assert!(!definitively_missing(&q, Some(&old), None), "{q:?}");
        }
        // Setup tools reported, installs not: only what belt never installs.
        let mut setup = old.clone();
        setup.features.insert(SETUP_TOOLS_FEATURE.into());
        assert!(definitively_missing(
            &req(Requirement::Setup("protoc".into())),
            Some(&setup),
            None
        ));
        assert!(definitively_missing(
            &req(Requirement::Component("clippy".into())),
            Some(&setup),
            None
        ));
        assert!(!definitively_missing(
            &req(Requirement::Setup("cargo-nextest".into())),
            Some(&setup),
            None
        ));
    }

    #[test]
    fn only_a_lack_the_worker_reported_for_good_is_definitive() {
        let mut report = report();
        let req = |requires: Vec<Requirement>| ExecutionRequirements {
            profile: None,
            requires,
        };
        let docker = req(vec![Requirement::Feature(DOCKER_ENGINE_FEATURE.into())]);
        assert!(!missing(&docker, Some(&report)).is_empty());
        assert!(!definitively_missing(&docker, Some(&report), None));
        let os = req(vec![Requirement::Os("linux".into())]);
        assert!(definitively_missing(&os, Some(&report), None));
        assert!(!definitively_missing(&os, None, None));
        // A valid report without worker_capabilities_v1 says nothing for good.
        let mut unversioned = report.clone();
        unversioned.features.remove(FEATURE);
        assert!(unversioned.validate());
        assert!(!definitively_missing(&os, Some(&unversioned), None));
        report.tools.insert("node".into(), ToolObservation::Unknown);
        let node = req(vec![Requirement::Tool("node".into())]);
        assert!(!definitively_missing(&node, Some(&report), None));
        // No entry at all: not measured, so not a lasting lack.
        for absent in [
            Requirement::Tool("ruby".into()),
            Requirement::Prepare("ruby".into()),
        ] {
            let absent = req(vec![absent]);
            assert!(!missing(&absent, Some(&report)).is_empty());
            assert!(!definitively_missing(&absent, Some(&report), None));
        }
        report
            .tools
            .insert("node".into(), ToolObservation::Unavailable);
        assert!(definitively_missing(&node, Some(&report), None));
        report.features.insert(DOCKER_ENGINE_FEATURE.into());
        assert!(!definitively_missing(&docker, Some(&report), None));
    }

    #[test]
    fn a_missing_docker_engine_says_how_to_start_one() {
        let docker = unmet_line(&Requirement::Feature(DOCKER_ENGINE_FEATURE.into()));
        assert!(docker.starts_with(DOCKER_ENGINE_FEATURE), "{docker}");
        assert!(docker.contains("service containers"), "{docker}");
        assert!(docker.contains("`docker info` must answer"), "{docker}");
        // Any other feature keeps the plain line.
        let other = Requirement::Feature(SETUP_INSTALL_FEATURE.into());
        assert_eq!(unmet_line(&other), format!("{other:?} unavailable"));
    }

    #[test]
    fn a_missing_origin_base_feature_says_to_upgrade_and_is_asked_at_submit() {
        let line = unmet_line(&Requirement::Feature(ORIGIN_BASE_FEATURE.into()));
        assert!(line.starts_with(ORIGIN_BASE_FEATURE), "{line}");
        assert!(line.contains("origin base"), "{line}");
        assert!(line.contains("upgrade the worker"), "{line}");
        assert!(is_placement_feature(ORIGIN_BASE_FEATURE));
        assert!(is_placement_feature(DOCKER_ENGINE_FEATURE));
        for other in [SETUP_INSTALL_FEATURE, PREPARE_SKIP_FEATURE, FEATURE, ""] {
            assert!(!is_placement_feature(other), "{other}");
        }
        assert!(FEATURES.contains(&ORIGIN_BASE_FEATURE));
        assert!(Requirement::Feature(ORIGIN_BASE_FEATURE.into()).validate());
        assert_eq!(
            Requirement::parse("feature:origin_base_v1").unwrap(),
            Requirement::Feature(ORIGIN_BASE_FEATURE.into())
        );
    }
    /// With a frozen rust version, only that toolchain's components count.
    #[test]
    fn a_component_of_another_toolchain_does_not_meet_a_frozen_rust_version() {
        use crate::toolchain::{contract::FrozenBundle, versions::*};
        let scope = Scope::project("");
        let frozen = FrozenToolchains::freeze(
            Digest::of_bytes(b"source"),
            Digest::of_bytes(b"capture"),
            scope.clone(),
            &[Declaration {
                tool: ToolId::parse("rust").unwrap(),
                constraint: Constraint::parse("1.92.0").unwrap(),
                scope,
                location: Location {
                    path: "rust-toolchain".into(),
                    first_line: 1,
                    last_line: 1,
                },
            }],
            &[],
            &BTreeMap::new(),
            MatchPolicy::Exact,
        )
        .unwrap();
        let bundle = FrozenBundle::seal_exact(frozen).unwrap();
        let req = setup_req(vec![Requirement::Component("llvm-tools".into())]);
        let other = setup_report(
            &[],
            vec![rust_at("1.100.0", &["llvm-tools"]), rust_at("1.92.0", &[])],
        );
        assert!(missing_with_installable(&req, Some(&other), None).is_empty());
        let unmet = missing_with_installable(&req, Some(&other), Some(&bundle));
        assert_eq!(unmet, vec![unmet_line(&req.requires[0])]);
        let same = setup_report(&[], vec![rust_at("1.92.0", &["llvm-tools"])]);
        assert!(missing_with_installable(&req, Some(&same), Some(&bundle)).is_empty());
        // A tool beside it is checked as before, not as a component.
        let both = setup_req(vec![
            Requirement::Setup("cargo-x".into()),
            Requirement::Component("llvm-tools".into()),
        ]);
        let with_tool = setup_report(&["cargo-x"], vec![rust_at("1.92.0", &["llvm-tools"])]);
        assert!(missing_with_installable(&both, Some(&with_tool), Some(&bundle)).is_empty());
        // Unmet already by the plain check: said once.
        let none = setup_report(&[], vec![rust_at("1.92.0", &[])]);
        assert_eq!(
            missing_with_installable(&req, Some(&none), Some(&bundle)).len(),
            1
        );
    }

    /// A preparation is served only by a bundle selecting its toolchain.
    #[test]
    fn prepare_is_served_only_by_a_bundle_selecting_its_toolchain() {
        use crate::toolchain::{contract::FrozenBundle, versions::*};
        let scope = Scope::project("");
        let frozen = FrozenToolchains::freeze(
            Digest::of_bytes(b"source"),
            Digest::of_bytes(b"capture"),
            scope.clone(),
            &[Declaration {
                tool: ToolId::parse("rust").unwrap(),
                constraint: Constraint::parse("1.92.0").unwrap(),
                scope,
                location: Location {
                    path: "rust-toolchain".into(),
                    first_line: 1,
                    last_line: 1,
                },
            }],
            &[],
            &BTreeMap::new(),
            MatchPolicy::Exact,
        )
        .unwrap();
        let rust = FrozenBundle::seal_exact(frozen).unwrap();
        assert!(prepare_served("rust", Some(&rust)));
        assert!(!prepare_served("npm", Some(&rust)));
        assert!(!prepare_served("rust", None));
        assert_eq!(prepare_toolchain("npm"), "node");
    }

    #[test]
    fn setup_names_components_and_reports_are_bounded() {
        assert!(path_tool_name("cargo-llvm-cov"));
        assert!(path_tool_name("just"));
        assert!(!path_tool_name("cargo-"));
        assert!(!path_tool_name("node"));
        assert!(!path_tool_name("cargo-a/b"));
        assert!(!path_tool_name(&format!("cargo-{}", "x".repeat(64))));
        assert_eq!(
            component_name(
                "llvm-tools-preview-aarch64-apple-darwin",
                Some("aarch64-apple-darwin")
            ),
            "llvm-tools"
        );
        assert_eq!(
            component_name(" rustc-x86_64-apple-darwin", Some("x86_64-apple-darwin")),
            "rustc"
        );
        assert_eq!(
            component_name("rust-src", Some("aarch64-apple-darwin")),
            "rust-src"
        );
        assert_eq!(component_name("clippy-preview", None), "clippy");
        assert!(Requirement::Setup("cargo-nextest".into()).validate());
        assert!(!Requirement::Setup("git".into()).validate());
        assert!(Requirement::Component("llvm-tools".into()).validate());
        assert!(!Requirement::Component("llvm-tools-preview".into()).validate());
        assert!(!Requirement::Component("a b".into()).validate());
        let good = setup_report(&["cargo-a"], vec![rust_at("1.92.0", &["rustc"])]);
        assert!(good.validate());
        let names: Vec<String> = (0..=MAX_PATH_TOOLS).map(|i| format!("cargo-{i}")).collect();
        let at_cap = WorkerCapabilities {
            path_tools: names[..MAX_PATH_TOOLS].to_vec(),
            ..good.clone()
        };
        assert!(at_cap.validate());
        assert!(!WorkerCapabilities {
            path_tools: names,
            ..good.clone()
        }
        .validate());
        assert!(!setup_report(&["node"], vec![]).validate());
        let many: Vec<String> = (0..65).map(|i| format!("c{i}")).collect();
        let mut wide = rust_at("1.92.0", &[]);
        wide.components = many[..64].to_vec();
        assert!(setup_report(&[], vec![wide.clone()]).validate());
        wide.components = many;
        assert!(!setup_report(&[], vec![wide]).validate());
        assert!(!setup_report(&[], vec![rust_at("1.92.0", &["a/b"])]).validate());
    }
}
