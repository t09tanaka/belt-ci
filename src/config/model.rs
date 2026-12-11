//! Serde types for the two config files. Every table rejects unknown keys.

use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use std::fmt;

pub const SCHEMA_VERSION: u32 = 1;

// ---- user config -----------------------------------------------------------

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserConfig {
    pub schema_version: u32,
    pub coordinator: Option<Coordinator>,
    pub scheduler: Option<Scheduler>,
    /// Values a project may override: the lowest file layer.
    pub defaults: Option<Defaults>,
    #[serde(default)]
    pub workers: Vec<Worker>,
    /// What this parent accepts. Only the user's file has it: a project
    /// cannot widen what its own runs are allowed.
    pub policy: Option<Policy>,
    /// The append-only audit log (`[audit]`).
    pub audit: Option<Audit>,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    /// Repositories runs may come from (`github:<owner>/<name>`,
    /// `github:<owner>/*`, `root:<commit>`); none listed: any.
    pub allowed_repos: Option<Vec<String>>,
}

/// `[audit]`: where and how much of the audit log is kept.
#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Audit {
    pub enabled: Option<bool>,
    /// The live file; absent: `<state>/audit.jsonl`.
    pub path: Option<String>,
    /// Size at which the live file is rotated.
    pub max_bytes: Option<u64>,
    /// Rotated files kept beside the live one.
    pub max_files: Option<u32>,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Coordinator {
    pub local_worker: Option<bool>,
    /// Priority of the parent's local worker (bigger is preferred).
    pub local_worker_priority: Option<i64>,
    /// The name the local worker is shown and addressed by; its id is kept.
    pub local_worker_display_name: Option<String>,
    pub heartbeat_seconds: Option<u64>,
    pub stale_seconds: Option<u64>,
    pub lease_seconds: Option<u64>,
    pub term_grace_seconds: Option<u64>,
    /// How long a worker keeps an install that `workers sync` started when
    /// nobody asks about it any more, before it lets go of the install.
    pub warmup_idle_seconds: Option<u64>,
    pub max_active_task: Option<u32>,
    pub log_spool_limit_bytes: Option<u64>,
    pub retention_days: Option<u32>,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scheduler {
    pub strategy: Option<Strategy>,
    pub forecast_ttl_ms: Option<u64>,
    pub prefetch_per_worker: Option<u32>,
    pub priority_step_seconds: Option<u64>,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Defaults {
    pub timeout_seconds: Option<u64>,
    pub toolchain_match: Option<ToolchainMatch>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub id: String,
    pub ssh: String,
    /// Absolute path of `belt` on the worker host, written by
    /// `workers add --install`. Absent: the name is looked up on ssh's PATH.
    pub binary: Option<String>,
    pub service_mode: Option<ServiceMode>,
    #[serde(default)]
    pub labels: Vec<String>,
    pub ephemeral: Option<bool>,
    /// Placement preference, bigger is preferred. Range-checked in resolve.
    pub priority: Option<i64>,
    /// The name the worker is shown and addressed by; `id` is kept.
    pub display_name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    EarliestFinish,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ServiceMode {
    User,
    SystemUser,
}

// ---- project config --------------------------------------------------------

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectConfig {
    pub schema_version: u32,
    pub source: Option<Source>,
    pub execution: Option<Execution>,
    pub toolchain: Option<Toolchain>,
    pub ci: Option<Ci>,
    #[serde(default)]
    pub outputs: Vec<Output>,
    pub prepare: Option<Prepare>,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub mode: Option<SourceMode>,
    pub include: Option<Vec<String>>,
    pub exclude: Option<Vec<String>>,
    pub secret_files: Option<Vec<SecretFile>>,
}

/// `"glob"` or `{ glob = "...", required = true }`, as in `.local-ci.toml`.
///
/// Deserialize is written by hand: with `#[serde(untagged)]` a typo inside the
/// table would only say "did not match any variant", losing the key name.
#[derive(Debug, Clone, PartialEq)]
pub enum SecretFile {
    Glob(String),
    Full(SecretFileFull),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretFileFull {
    pub glob: String,
    #[serde(default)]
    pub required: bool,
}

struct SecretFileVisitor;

impl<'de> Visitor<'de> for SecretFileVisitor {
    type Value = SecretFile;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a glob string or a table { glob = \"...\", required = true }")
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<SecretFile, E> {
        Ok(SecretFile::Glob(v.to_string()))
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<SecretFile, A::Error> {
        SecretFileFull::deserialize(de::value::MapAccessDeserializer::new(map))
            .map(SecretFile::Full)
    }
}

impl<'de> Deserialize<'de> for SecretFile {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(SecretFileVisitor)
    }
}

/// A `secret_files` entry, normalised.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SecretSpec {
    pub glob: String,
    pub required: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceMode {
    Worktree,
    Commit,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    pub profile: Option<String>,
    pub requires: Option<Vec<String>>,
    pub pass_env: Option<Vec<String>>,
    pub timeout_seconds: Option<u64>,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Toolchain {
    #[serde(rename = "match")]
    pub match_: Option<ToolchainMatch>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolchainMatch {
    Exact,
    Minor,
    Major,
    Any,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ci {
    /// Replay and fixture declarations for one captured job.
    #[serde(default)]
    pub sharding: Vec<ShardPolicy>,
    pub workflows_dirs: Option<Vec<String>>,
    /// Workflows (`ci.yml`) or jobs (`ci.yml:e2e`) whose results are never
    /// reused. Same format as `no-cache` in `.local-ci.toml`.
    pub no_cache: Option<Vec<String>>,
    pub status_context: Option<String>,
    pub unsupported: Option<Unsupported>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ShardPolicy {
    /// Repository-relative workflow file and job id.
    pub workflow: String,
    pub job: String,
    /// How databases, ports, containers and browser profiles are isolated.
    pub isolation: Option<String>,
    /// False vetoes retry; browser runners require an explicit true.
    pub allow_retry: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Unsupported {
    Error,
    Warn,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    pub name: String,
    pub paths: Vec<String>,
    pub required: Option<bool>,
    pub when: Option<OutputWhen>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputWhen {
    Always,
    Success,
    Failure,
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Prepare {
    pub commands: Vec<Vec<String>>,
}
