//! What a worker and the parent say when no worker can resolve a task's
//! toolchain requirements (spec 22.1): per worker, the requirement it could
//! not meet, what it has of that tool, and the commands that would give it
//! one. Pure: it reads the worker's report only, and runs nothing.
use super::capability::{ToolObservation, WorkerCapabilities};
use super::registry::{MISE_INSTALL_HINT, MISE_TOOLS};
use super::versions::{Constraint, EffectiveRequirement};

/// Versions of one tool a line lists at most.
const MAX_LISTED: usize = 6;
/// Workers the parent's refusal names at most.
pub const MAX_WORKERS: usize = 4;
/// Characters of one worker's reason the parent's refusal keeps.
const MAX_REASON_CHARS: usize = 400;
/// How a worker's own refusal to resolve a requirement begins.
pub const RESOLVE_REQUIRED: &str = "toolchain resolve required: ";
/// What a newly installed version needs before a worker counts it: the
/// installed versions are read when the resident starts (spec 22.1).
const RESTART: &str = "then restart that worker's belt resident so it detects the new version";

/// The version a person installs to meet `requirement`, written as the
/// tool's own installer takes it: a pinned version as it is, a range of one
/// minor (`>=3.13.0 <3.14.0-0`) as `3.13`, of one major as `22`, and Rust's
/// `stable` channel as `stable`. `None` for anything else, which names no
/// single install.
pub fn install_target(requirement: &EffectiveRequirement) -> Option<String> {
    let mut found = None;
    for constraint in &requirement.constraints {
        let target = match constraint {
            Constraint::Distribution { version, .. } => Some(version.to_string()),
            Constraint::Range(range) => range_target(&range.to_string()),
            Constraint::Resolve(channel)
                if requirement.tool.as_str() == "rust" && channel == "stable" =>
            {
                Some(channel.clone())
            }
            _ => None,
        };
        // A pinned version is the most specific of the constraints.
        match target {
            Some(t) if node_semver::Version::parse(&t).is_ok() => return Some(t),
            Some(t) => found = found.or(Some(t)),
            None => {}
        }
    }
    found
}

/// `1.2.3` for a single version, `X.Y` for `>=X.Y.0 <X.(Y+1).0-0`, `X` for
/// `>=X.0.0 <(X+1).0.0-0`.
fn range_target(text: &str) -> Option<String> {
    let text = text.trim();
    if let Ok(version) = node_semver::Version::parse(text) {
        return Some(version.to_string());
    }
    let (low, high) = text.split_once(' ')?;
    let low = node_semver::Version::parse(low.strip_prefix(">=")?).ok()?;
    let high = high.strip_prefix('<')?.strip_suffix("-0")?;
    let high = node_semver::Version::parse(high).ok()?;
    if low.patch != 0 || high.patch != 0 || !low.pre_release.is_empty() {
        return None;
    }
    if high.major == low.major && high.minor == low.minor + 1 {
        return Some(format!("{}.{}", low.major, low.minor));
    }
    if low.minor == 0 && high.major == low.major + 1 && high.minor == 0 {
        return Some(low.major.to_string());
    }
    None
}

/// The commands that give a worker a version of `requirement`'s tool:
/// rustup for Rust and mise for the tools mise installs, each with how to get
/// the installer itself when the worker has none (`installer`), and the
/// restart that makes the worker see the version.
pub fn fix(requirement: &EffectiveRequirement, installer: bool) -> String {
    let tool = requirement.tool.as_str();
    let wanted = wanted(requirement);
    let target = install_target(requirement);
    // A channel, an alias or an expression (other than Rust's `stable`)
    // resolves only from what a worker has: no install names it.
    let alias = requirement.constraints.iter().find_map(|c| match c {
        Constraint::Resolve(_)
        | Constraint::Expression(_)
        | Constraint::VersionFileExpression(_) => Some(c.describe()),
        _ => None,
    });
    if let (Some(alias), None) = (alias, &target) {
        return format!("write a concrete {tool} version in place of `{alias}`");
    }
    let install = match (tool, &target) {
        ("rust", Some(t)) => format!("`rustup toolchain install {t}`"),
        ("rust", None) => format!("`rustup toolchain install <a version in {wanted}>`"),
        (t, Some(v)) if MISE_TOOLS.contains(&t) => format!("`mise install {t}@{v}`"),
        (t, None) if MISE_TOOLS.contains(&t) => {
            format!("`mise install {t}@<a version in {wanted}>`")
        }
        (t, _) => return format!("install {t} {wanted} on that worker, {RESTART}"),
    };
    let get = match (tool, installer) {
        (_, true) => String::new(),
        ("rust", false) => "install rustup (https://rustup.rs), then ".into(),
        (_, false) => format!("{MISE_INSTALL_HINT}, then "),
    };
    format!("{get}{install}, {RESTART}")
}

/// [`fix`] for the exact version `concrete` of `tool` a run was frozen to.
pub fn fix_pinned(tool: &str, concrete: &str, installer: bool) -> Option<String> {
    let requirement = EffectiveRequirement {
        tool: super::versions::ToolId::parse(tool).ok()?,
        constraints: vec![Constraint::parse(concrete).ok()?],
        provenance: Vec::new(),
    };
    Some(fix(&requirement, installer))
}

/// The constraints of `requirement` as a person reads them.
fn wanted(requirement: &EffectiveRequirement) -> String {
    let all: Vec<String> = requirement
        .constraints
        .iter()
        .map(Constraint::describe)
        .collect();
    all.join(",")
}

/// What `report` has of `requirement`'s tool: the versions the user's
/// rustup (Rust) or version managers have, and the version on the profile
/// PATH. `none` when it has nothing.
pub fn found(requirement: &EffectiveRequirement, report: &WorkerCapabilities) -> String {
    let tool = requirement.tool.as_str();
    let mut versions: Vec<node_semver::Version> = if tool == "rust" {
        report
            .rustup
            .iter()
            .filter_map(|r| node_semver::Version::parse(&r.version).ok())
            .collect()
    } else {
        report
            .installs
            .iter()
            .filter(|i| i.tool == tool)
            .filter_map(|i| node_semver::Version::parse(&i.version).ok())
            .collect()
    };
    versions.sort();
    versions.dedup();
    versions.reverse();
    let mut parts = Vec::new();
    if !versions.is_empty() {
        let mut listed: Vec<String> = versions
            .iter()
            .take(MAX_LISTED)
            .map(|v| v.to_string())
            .collect();
        if versions.len() > MAX_LISTED {
            listed.push(format!("{} more", versions.len() - MAX_LISTED));
        }
        let manager = if tool == "rust" {
            "rustup"
        } else {
            "installed"
        };
        parts.push(format!("{manager} {}", listed.join(", ")));
    }
    let on_path: Vec<String> = report
        .tools
        .iter()
        .filter(|(name, _)| super::contract::canonical_tool(name) == tool)
        .filter_map(|(name, seen)| match seen {
            ToolObservation::Available { version, .. } => Some(format!(
                "{name} {}",
                version.strip_prefix('v').unwrap_or(version)
            )),
            _ => None,
        })
        .collect();
    if !on_path.is_empty() {
        parts.push(format!("PATH {}", on_path.join(", ")));
    }
    if parts.is_empty() {
        "none".into()
    } else {
        parts.join("; ")
    }
}

/// A worker's refusal of a requirement it could not resolve: what was
/// wanted, what it has, and the fix.
pub fn resolve_refusal(
    requirement: &EffectiveRequirement,
    report: &WorkerCapabilities,
    installer: bool,
) -> String {
    format!(
        "{RESOLVE_REQUIRED}{} {} wanted, found {}; fix: {}",
        requirement.tool.as_str(),
        wanted(requirement),
        found(requirement, report),
        fix(requirement, installer)
    )
}

/// The parent's refusal when no worker proposed a coherent resolution: the
/// requirements, then what each asked worker answered (`answers`, worker id
/// and reason, in the order asked). A worker's own prefix is left out.
pub fn no_proposal(requirements: &str, answers: &[(String, String)]) -> String {
    let mut line =
        format!("toolchain resolve required: no coherent worker proposal ({requirements})");
    for (worker, reason) in answers.iter().take(MAX_WORKERS) {
        let reason = reason.strip_prefix(RESOLVE_REQUIRED).unwrap_or(reason);
        let mut kept: String = reason.chars().take(MAX_REASON_CHARS).collect();
        if reason.chars().count() > MAX_REASON_CHARS {
            kept.push('…');
        }
        line.push_str(&format!(" | {worker}: {kept}"));
    }
    if answers.len() > MAX_WORKERS {
        line.push_str(&format!(
            " | {} more worker(s)",
            answers.len() - MAX_WORKERS
        ));
    }
    line
}

/// What the parent records for a worker that gave no answer in time.
pub const NOT_ANSWERED: &str = "did not answer in time";
/// What the parent records for a worker whose link confirmed no answer.
pub const NO_ANSWER: &str = "gave no answer (the request was not confirmed)";
/// What the parent records for a worker whose proposal did not match.
pub const INCOHERENT: &str = "proposed a resolution that does not match the request";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::Digest;
    use crate::toolchain::capability::{DetectedInstall, DetectedRustup};
    use crate::toolchain::versions::ToolId;

    fn requirement(tool: &str, values: &[&str]) -> EffectiveRequirement {
        EffectiveRequirement {
            tool: ToolId::parse(tool).unwrap(),
            constraints: values
                .iter()
                .map(|v| Constraint::parse(v).unwrap())
                .collect(),
            provenance: Vec::new(),
        }
    }

    fn report() -> WorkerCapabilities {
        let id = Digest::of_bytes(b"profile");
        let mut report = WorkerCapabilities {
            disk_free_bytes: None,
            resource_budget: None,
            cpu_cores: None,
            memory_bytes: None,
            schema_version: 1,
            os: "macos".into(),
            arch: "aarch64".into(),
            profile: "default".into(),
            profile_digest: id.clone(),
            execution_uid: 501,
            protocol_versions: vec![1],
            profile_fingerprint: id,
            tools: Default::default(),
            features: Default::default(),
            rustup: Vec::new(),
            installs: Vec::new(),
            path_tools: Vec::new(),
        };
        report.tools.insert(
            "rustc".into(),
            ToolObservation::Available {
                version: "1.92.0".into(),
                identity: Digest::of_bytes(b"rustc"),
            },
        );
        report.rustup = [("1.92.0-host", "1.92.0"), ("1.100.0-host", "1.100.0")]
            .iter()
            .map(|(name, version)| DetectedRustup {
                name: (*name).into(),
                version: (*version).into(),
                bin: format!("/rustup/{name}/bin").into(),
                rustc: Digest::of_bytes(name.as_bytes()),
                cargo: Digest::of_bytes(version.as_bytes()),
                components: Vec::new(),
            })
            .collect();
        report.installs = vec![DetectedInstall {
            tool: "node".into(),
            version: "22.23.5".into(),
            source: "mise".into(),
            bin: "/mise/node/22.23.5/bin".into(),
            identity: Digest::of_bytes(b"node"),
        }];
        report
    }

    #[test]
    fn a_minor_or_major_range_and_a_pin_name_one_install() {
        assert_eq!(
            install_target(&requirement("python", &["3.13"])).as_deref(),
            Some("3.13")
        );
        assert_eq!(
            install_target(&requirement("node", &["22"])).as_deref(),
            Some("22")
        );
        assert_eq!(
            install_target(&requirement("node", &["22.23.5", "22"])).as_deref(),
            Some("22.23.5")
        );
        assert_eq!(
            install_target(&requirement("rust", &["stable"])).as_deref(),
            Some("stable")
        );
        assert_eq!(install_target(&requirement("node", &["lts/*"])), None);
        assert_eq!(install_target(&requirement("node", &[">=18.2.0"])), None);
        assert_eq!(install_target(&requirement("node", &["^18.2.1"])), None);
    }

    #[test]
    fn a_worker_without_the_version_says_what_it_has_and_how_to_get_it() {
        let python = requirement("python", &["3.13"]);
        assert_eq!(
            resolve_refusal(&python, &report(), true),
            "toolchain resolve required: python >=3.13.0 <3.14.0-0 wanted, found none; \
             fix: `mise install python@3.13`, then restart that worker's belt resident \
             so it detects the new version"
        );
        let without_mise = resolve_refusal(&python, &report(), false);
        assert!(without_mise.contains(MISE_INSTALL_HINT), "{without_mise}");
        assert!(
            without_mise.contains("then `mise install python@3.13`"),
            "{without_mise}"
        );
        let rust = requirement("rust", &["1.89"]);
        let line = resolve_refusal(&rust, &report(), true);
        assert!(
            line.contains(
                "rust >=1.89.0 <1.90.0-0 wanted, found rustup 1.100.0, 1.92.0; PATH rustc 1.92.0"
            ),
            "{line}"
        );
        assert!(line.contains("`rustup toolchain install 1.89`"), "{line}");
        let node = requirement("node", &["20"]);
        assert!(resolve_refusal(&node, &report(), true).contains("found installed 22.23.5;"));
    }

    #[test]
    fn a_range_with_no_single_install_and_an_unmanaged_tool_still_say_what_to_do() {
        let open = fix(&requirement("node", &[">=18.2.0"]), true);
        assert!(
            open.starts_with("`mise install node@<a version in >=18.2.0>`"),
            "{open}"
        );
        let flutter = fix(&requirement("flutter", &["3.24.0"]), true);
        assert!(
            flutter.starts_with("install flutter 3.24.0 on that worker"),
            "{flutter}"
        );
        assert_eq!(
            fix(&requirement("node", &["lts/*"]), true),
            "write a concrete node version in place of `lts/*`"
        );
        // A pinned version no installer of the worker serves.
        let line = crate::toolchain::capability::toolchain_refusal(
            "rust",
            "1.100.0",
            &crate::toolchain::registry::Unavailable::Unconfigured,
            Some(&crate::toolchain::registry::Unavailable::Unconfigured),
            true,
            false,
        );
        assert!(
            line.starts_with(crate::toolchain::capability::TOOLCHAIN_UNSERVABLE)
                && line.contains("; fix: install rustup (https://rustup.rs), then `rustup toolchain install 1.100.0`"),
            "{line}"
        );
        let rustup = fix(&requirement("rust", &["1.100.0"]), false);
        assert!(
            rustup.starts_with(
                "install rustup (https://rustup.rs), then `rustup toolchain install 1.100.0`"
            ),
            "{rustup}"
        );
    }

    #[test]
    fn the_parent_names_each_worker_once_and_stays_bounded() {
        let answers = vec![
            (
                "local".to_string(),
                "toolchain resolve required: python 3.13 wanted, found none".to_string(),
            ),
            ("mini".to_string(), NOT_ANSWERED.to_string()),
        ];
        assert_eq!(
            no_proposal("python=>=3.13.0 <3.14.0-0", &answers),
            "toolchain resolve required: no coherent worker proposal (python=>=3.13.0 <3.14.0-0) \
             | local: python 3.13 wanted, found none | mini: did not answer in time"
        );
        assert_eq!(
            no_proposal("node=20", &[]),
            "toolchain resolve required: no coherent worker proposal (node=20)"
        );
        let many: Vec<(String, String)> = (0..6)
            .map(|i| (format!("w{i}"), "x".repeat(1000)))
            .collect();
        let line = no_proposal("node=20", &many);
        assert_eq!(line.matches(" | w").count(), MAX_WORKERS);
        assert!(line.ends_with(" | 2 more worker(s)"), "{line}");
        assert!(line.chars().count() < 2000);
    }
}
