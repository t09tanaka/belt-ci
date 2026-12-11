//! The decisions of the `node_modules` cache (see [`super`]) that read no
//! file and run nothing: which step is an install the cache may stand in
//! for, which lifecycle scripts it may skip, which variables reach an
//! install, and the key.

use crate::build_cache as bc;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Component, Path};

/// Changes when what an entry holds, or what its key covers, changes.
pub const SCHEMA: u32 = 1;

/// The lock files of the package managers, in a package's directory.
pub const LOCKFILES: [&str; 6] = [
    "package-lock.json",
    "npm-shrinkwrap.json",
    "pnpm-lock.yaml",
    "yarn.lock",
    "bun.lock",
    "bun.lockb",
];

/// The files beside a `package.json` that change what an install does.
pub const CONFIG_FILES: [&str; 6] = [
    ".npmrc",
    ".yarnrc",
    ".yarnrc.yml",
    ".pnpmfile.cjs",
    "pnpm-workspace.yaml",
    "bunfig.toml",
];

/// What the known lifecycle scripts read (`patch-package`, `prisma
/// generate`): a part of the key, so that what they wrote into
/// `node_modules` is always theirs.
pub const POSTINSTALL_INPUTS: [&str; 3] = ["patches", "prisma", "schema.prisma"];

/// The lifecycle scripts of a package that an install runs (npm runs
/// `prepublish` and `dependencies` too, pnpm `pnpm:devPreinstall`).
pub const LIFECYCLE: [&str; 9] = [
    "preinstall",
    "install",
    "postinstall",
    "prepublish",
    "preprepare",
    "prepare",
    "postprepare",
    "dependencies",
    "pnpm:devPreinstall",
];

/// The prefixes of a dependency that is a directory or a file of the
/// checkout rather than a package of the registry.
const LOCAL_SPECS: [&str; 7] = ["file:", "link:", "portal:", "./", "../", "/", "~/"];

/// The files that configure prisma other than its schema: where it reads
/// the schema and where it writes cannot be told without running them.
pub const PRISMA_CONFIGS: [&str; 6] = [
    "prisma.config.ts",
    "prisma.config.mts",
    "prisma.config.cts",
    "prisma.config.js",
    "prisma.config.mjs",
    "prisma.config.cjs",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pm {
    Npm,
    Pnpm,
    Yarn,
    Bun,
}

/// What a word after the install command is.
#[derive(Debug, PartialEq)]
enum Flag {
    /// changes only what the install prints or how it fetches
    Quiet,
    /// installs exactly what the lock file says
    Frozen,
    /// changes what is installed: part of the key, as written here
    Keep(String),
    /// as `Keep`, with the next word as its value (`-w web`)
    Value(&'static str),
    Unknown,
}

/// `--name=value` with a value out of `allowed` (any non-empty value when
/// `allowed` is empty): `Keep`, else `Unknown`. `None` when `w` is not `--name=...`.
fn valued(w: &str, name: &str, allowed: &[&str]) -> Option<Flag> {
    let v = w.strip_prefix(name)?.strip_prefix('=')?;
    let ok = !v.is_empty() && (allowed.is_empty() || allowed.contains(&v));
    Some(if ok {
        Flag::Keep(w.to_string())
    } else {
        Flag::Unknown
    })
}

/// `--name=<non-empty>`, which changes only what is printed.
fn quiet_valued(w: &str, name: &str) -> bool {
    w.strip_prefix(name)
        .and_then(|r| r.strip_prefix('='))
        .is_some_and(|v| !v.is_empty())
}

impl Pm {
    pub fn program(self) -> &'static str {
        match self {
            Pm::Npm => "npm",
            Pm::Pnpm => "pnpm",
            Pm::Yarn => "yarn",
            Pm::Bun => "bun",
        }
    }

    /// The lock files an install of this manager reads: one must be there.
    pub fn lockfiles(self) -> &'static [&'static str] {
        match self {
            Pm::Npm => &LOCKFILES[..2],
            Pm::Pnpm => &LOCKFILES[2..3],
            Pm::Yarn => &LOCKFILES[3..4],
            Pm::Bun => &LOCKFILES[4..],
        }
    }

    fn flag(self, w: &str) -> Flag {
        match self {
            Pm::Npm => npm_flag(w),
            Pm::Pnpm => pnpm_flag(w),
            Pm::Yarn => yarn_flag(w),
            Pm::Bun => bun_flag(w),
        }
    }
}

fn npm_flag(w: &str) -> Flag {
    match w {
        "--prefer-offline" | "--no-audit" | "--no-fund" | "--no-progress" | "--silent" | "-s"
        | "--quiet" | "-q" => Flag::Quiet,
        "--production" | "--ignore-scripts" | "--legacy-peer-deps" | "--workspaces" => {
            Flag::Keep(w.to_string())
        }
        "-w" | "--workspace" => Flag::Value("--workspace"),
        _ if quiet_valued(w, "--loglevel") => Flag::Quiet,
        _ => valued(w, "--omit", &["dev", "optional", "peer"])
            .or_else(|| valued(w, "--include", &["prod", "dev", "optional", "peer"]))
            .or_else(|| valued(w, "--workspace", &[]))
            .unwrap_or(Flag::Unknown),
    }
}

fn pnpm_flag(w: &str) -> Flag {
    match w {
        "--prefer-offline" | "--silent" | "-s" => Flag::Quiet,
        "--frozen-lockfile" => Flag::Frozen,
        "--prod" | "-P" | "--production" => Flag::Keep("--prod".into()),
        "--dev" | "-D" => Flag::Keep("--dev".into()),
        "--no-optional" | "--ignore-scripts" => Flag::Keep(w.to_string()),
        _ if quiet_valued(w, "--reporter") || quiet_valued(w, "--loglevel") => Flag::Quiet,
        _ => Flag::Unknown,
    }
}

fn yarn_flag(w: &str) -> Flag {
    match w {
        "--prefer-offline" | "--silent" | "-s" | "--non-interactive" | "--no-progress" => {
            Flag::Quiet
        }
        "--frozen-lockfile" | "--immutable" => Flag::Frozen,
        "--production" | "--ignore-scripts" | "--ignore-optional" | "--ignore-engines" => {
            Flag::Keep(w.to_string())
        }
        _ => Flag::Unknown,
    }
}

fn bun_flag(w: &str) -> Flag {
    match w {
        "--silent" | "--no-progress" | "--no-summary" => Flag::Quiet,
        "--frozen-lockfile" => Flag::Frozen,
        "--production" | "-p" => Flag::Keep("--production".into()),
        "--ignore-scripts" => Flag::Keep(w.to_string()),
        _ => Flag::Unknown,
    }
}

/// An install the cache may stand in for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Install {
    pub pm: Pm,
    /// The flags that change what is installed, as one spelling, sorted.
    pub flags: Vec<String>,
}

impl Install {
    /// The install as one text: `npm ci --omit=dev`, `pnpm install
    /// --frozen-lockfile`. Two commands that install the same are one text.
    pub fn command(&self) -> String {
        let mut words = vec![self.pm.program()];
        words.push(if self.pm == Pm::Npm {
            "ci"
        } else {
            "install --frozen-lockfile"
        });
        words.extend(self.flags.iter().map(String::as_str));
        words.join(" ")
    }

    /// The install runs no lifecycle script.
    pub fn ignores_scripts(&self) -> bool {
        self.flags.iter().any(|f| f == "--ignore-scripts")
    }
}

/// A character a plain command may have: no quote, variable, glob,
/// redirection, pipe, list or substitution of the shell.
fn plain(c: char) -> bool {
    c.is_ascii_alphanumeric() || " \t-_=./@:,+".contains(c)
}

/// The install `script` is, when it is one command alone that installs
/// exactly what the lock file says: `npm ci`, `pnpm install
/// --frozen-lockfile`, `yarn install --frozen-lockfile` (or `--immutable`,
/// or without `install`) or `bun install --frozen-lockfile` (`i` for
/// `install` where the manager takes it), with flags it knows. Anything else
/// (another command, a second line that is not a comment, a word of the
/// shell, a flag it does not know, an argument) is `None`: the step runs as
/// it is.
pub fn parse_install_command(script: &str) -> Option<Install> {
    let mut lines = script
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'));
    let line = lines.next()?;
    if lines.next().is_some() || !line.chars().all(plain) {
        return None;
    }
    let words: Vec<&str> = line.split_whitespace().collect();
    let (pm, rest) = match words.as_slice() {
        ["npm", "ci" | "clean-install", rest @ ..] => (Pm::Npm, rest),
        ["pnpm", "install" | "i", rest @ ..] => (Pm::Pnpm, rest),
        ["yarn", "install", rest @ ..] | ["yarn", rest @ ..] => (Pm::Yarn, rest),
        ["bun", "install" | "i", rest @ ..] => (Pm::Bun, rest),
        _ => return None,
    };
    let mut frozen = false;
    let mut flags = Vec::new();
    let mut it = rest.iter();
    while let Some(w) = it.next() {
        match pm.flag(w) {
            Flag::Quiet => {}
            Flag::Frozen => frozen = true,
            Flag::Keep(f) => flags.push(f),
            Flag::Value(name) => {
                let v = it.next().filter(|v| !v.starts_with('-'))?;
                flags.push(format!("{name}={v}"));
            }
            Flag::Unknown => return None,
        }
    }
    // `npm ci` is frozen by itself; the others say so
    if pm != Pm::Npm && !frozen {
        return None;
    }
    flags.sort();
    flags.dedup();
    Some(Install { pm, flags })
}

// ---------------------------------------------------------- lifecycle

/// What the lifecycle scripts of a package run that the cache must look at.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Lifecycle {
    /// `prisma generate`: it writes into `node_modules` only when its
    /// generators are the default client (see [`prisma_writes_outside`]).
    pub prisma: bool,
}

/// What a command of a lifecycle script is, when the cache knows it.
#[derive(Debug, PartialEq)]
enum Known {
    /// writes nothing a later step needs (`husky` sets up git hooks) or only
    /// into `node_modules` from inputs in the key (`patch-package`)
    Safe,
    Prisma,
}

/// One command of a lifecycle script (the script split at `&&`), with an
/// `npx` in front or `|| true` behind.
fn known(command: &str) -> Option<Known> {
    let words: Vec<&str> = command.split_whitespace().collect();
    let words = match words.as_slice() {
        ["npx", rest @ ..] if !rest.is_empty() => rest,
        w => w,
    };
    let words = match words {
        [rest @ .., "||", "true"] => rest,
        w => w,
    };
    match words {
        [] | ["husky"] | ["husky", "install"] | ["patch-package"] => Some(Known::Safe),
        ["prisma", "generate"] => Some(Known::Prisma),
        _ => None,
    }
}

/// Whether skipping the install keeps all that the lifecycle scripts of the
/// package (`package_json`, its text) would have done: each command of each
/// script ([`LIFECYCLE`]) is empty, `husky` (`husky install`),
/// `patch-package` or `prisma generate`. `Err` with the reason otherwise:
/// a script the cache does not know may write outside `node_modules`, and
/// that would be missing after a restore.
pub fn lifecycle(package_json: &str) -> Result<Lifecycle, String> {
    let v: Value = serde_json::from_str(package_json).map_err(|e| format!("package.json: {e}"))?;
    let mut out = Lifecycle::default();
    let Some(scripts) = v.get("scripts").and_then(Value::as_object) else {
        return Ok(out);
    };
    for name in LIFECYCLE {
        let Some(script) = scripts.get(name) else {
            continue;
        };
        let text = script.as_str().unwrap_or_default();
        for command in text.split("&&") {
            match known(command) {
                Some(Known::Safe) if script.is_string() => {}
                Some(Known::Prisma) => out.prisma = true,
                _ => {
                    return Err(format!(
                        "its `{name}` script ({script}) may write outside node_modules"
                    ))
                }
            }
        }
    }
    Ok(out)
}

/// A `generator` block of the prisma schema `schema` sets `output`: the
/// client goes there, which may be outside `node_modules`.
pub fn prisma_writes_outside(schema: &str) -> bool {
    // in a generator block: whether it is the default client so far
    let mut generator: Option<bool> = None;
    for line in schema.lines().map(str::trim) {
        if line.split_whitespace().next() == Some("generator") {
            generator = Some(false);
            continue;
        }
        let Some(client) = generator.as_mut() else {
            continue;
        };
        if line.starts_with('}') {
            if !*client {
                return true;
            }
            generator = None;
        } else if let Some(v) = assignment(line, "provider") {
            *client = v == "\"prisma-client-js\"";
        } else if assignment(line, "output").is_some() {
            return true;
        }
    }
    // a block that does not end cannot be told
    generator.is_some()
}

/// The value of `name = value` in a line of a prisma schema.
fn assignment<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    line.strip_prefix(name)?
        .trim_start()
        .strip_prefix('=')
        .map(str::trim)
}

/// Why a dependency of the package (`package_json`, its text) is not all
/// in the lock file, if one is not: a directory or file of the checkout
/// (`file:`, `link:`, `portal:` or a path), whose content an install copies
/// or links, or an injected one (`dependenciesMeta`). The key could not see
/// its content change.
pub fn local_dependency(package_json: &str) -> Option<String> {
    let v: Value = serde_json::from_str(package_json).ok()?;
    for section in [
        "dependencies",
        "devDependencies",
        "optionalDependencies",
        "peerDependencies",
    ] {
        let Some(deps) = v.get(section).and_then(Value::as_object) else {
            continue;
        };
        for (name, spec) in deps {
            let spec = spec.as_str().unwrap_or_default();
            if LOCAL_SPECS.iter().any(|p| spec.starts_with(p)) {
                return Some(format!("its dependency {name} is {spec}, not a package"));
            }
        }
    }
    // what replaces a dependency anywhere in the tree (npm's `overrides`,
    // yarn's `resolutions`, pnpm's `pnpm.overrides`), nested or not
    let replaced = [
        v.get("overrides"),
        v.get("resolutions"),
        v.get("pnpm").and_then(|p| p.get("overrides")),
    ];
    for (field, r) in ["overrides", "resolutions", "pnpm.overrides"]
        .iter()
        .zip(replaced)
    {
        if let Some(spec) = r.and_then(local_spec_in) {
            return Some(format!("its {field} name {spec}, not a package"));
        }
    }
    v.get("dependenciesMeta")
        .and_then(Value::as_object)?
        .iter()
        .find(|(_, m)| m.get("injected") == Some(&Value::Bool(true)))
        .map(|(name, _)| format!("its dependency {name} is injected"))
}

/// The first text in `v` (an object's values, at any depth) that names a
/// directory or file of the checkout.
fn local_spec_in(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if LOCAL_SPECS.iter().any(|p| s.starts_with(p)) => Some(s.clone()),
        Value::Object(m) => m.values().find_map(local_spec_in),
        _ => None,
    }
}

/// Why the pnpm workspace file or the npm configuration beside a package
/// (their texts) make an install copy directories of the checkout, if they
/// do: an override in `pnpm-workspace.yaml` to a `file:` or `link:`, or
/// `inject-workspace-packages`.
pub fn local_config(pnpm_workspace: &str, npmrc: &str) -> Option<String> {
    if ["file:", "link:"]
        .iter()
        .any(|p| pnpm_workspace.contains(p))
    {
        return Some("pnpm-workspace.yaml names a directory of the checkout".into());
    }
    npmrc
        .lines()
        .any(|l| l.trim_start().starts_with("inject-workspace-packages"))
        .then(|| ".npmrc injects the workspace packages".into())
}

/// `package.json` configures prisma (`"prisma": {...}`: where the schema is).
pub fn prisma_configured(package_json: &str) -> bool {
    serde_json::from_str::<Value>(package_json).is_ok_and(|v| v.get("prisma").is_some())
}

/// `package.json` declares workspaces: its members are installed with it.
pub fn declares_workspaces(package_json: &str) -> bool {
    serde_json::from_str::<Value>(package_json).is_ok_and(|v| v.get("workspaces").is_some())
}

/// Yarn 2 and later (or a version that cannot be read) keep the state of an
/// install outside `node_modules` (`.yarn/install-state.gz`, `.pnp.cjs`).
pub fn yarn_berry(version: &str) -> bool {
    version
        .trim()
        .split('.')
        .next()
        .and_then(|m| m.parse::<u32>().ok())
        .is_none_or(|m| m >= 2)
}

/// `rel` names a directory under the one it is relative to ("" for that
/// one): no `..`, no root, no `.`.
pub fn is_plain_rel(rel: &str) -> bool {
    Path::new(rel)
        .components()
        .all(|c| matches!(c, Component::Normal(_)))
}

// ---------------------------------------------------------------- env

/// Whether a variable changes what an install puts in `node_modules`:
/// `NODE_ENV`, `NODE_OPTIONS`, npm's configuration (`npm_config_*` in any
/// case, except the ones that only say where npm keeps its own files or how
/// it prints), yarn's (`yarn_*`) and pnpm's (`pnpm_config_*`), prisma's
/// (`PRISMA_*`) and the switches of the packages that download in their
/// install script.
pub fn affects_install(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("npm_config_") {
        return !matches!(
            rest,
            "prefix" | "cache" | "loglevel" | "progress" | "fund" | "audit" | "update_notifier"
        );
    }
    lower.starts_with("yarn_")
        || lower.starts_with("pnpm_config_")
        || name.starts_with("PRISMA_")
        || matches!(
            name,
            "NODE_ENV"
                | "NODE_OPTIONS"
                | "PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD"
                | "CYPRESS_INSTALL_BINARY"
                | "ELECTRON_SKIP_BINARY_DOWNLOAD"
                | "PUPPETEER_SKIP_DOWNLOAD"
                | "PUPPETEER_SKIP_CHROMIUM_DOWNLOAD"
                | "HUSKY"
        )
}

/// The variables out of `vars` that [`affects_install`] (the last value of
/// a name), sorted, with each path of `places` in a value replaced by its
/// name (the workspace and the run's own directories differ from one run to
/// the next and would make every key new).
pub fn install_env<'a>(
    vars: impl IntoIterator<Item = (&'a str, &'a str)>,
    places: &[(&str, &str)],
) -> Vec<(String, String)> {
    let mut m: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in vars {
        if affects_install(k) {
            let v = places
                .iter()
                .filter(|(path, _)| !path.is_empty())
                .fold(v.to_string(), |v, (path, name)| v.replace(path, name));
            m.insert(k.to_string(), v);
        }
    }
    m.into_iter().collect()
}

// ---------------------------------------------------------------- key

/// What the key is made of. The lists are of (name, SHA-256 of the content).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct KeyInputs {
    /// The repository and OS of the run (the settings' `repo`): an install
    /// of one repository is never restored in another.
    pub repo: String,
    pub os_arch: String,
    /// The directory of the install, relative to the workspace ("" for its root).
    pub workdir: String,
    /// [`Install::command`]
    pub command: String,
    /// `node -v`
    pub node: String,
    /// `<pm> -v`
    pub pm_version: String,
    /// the lock files in the directory
    pub locks: Vec<(String, String)>,
    /// the `package.json` of the directory and of its workspace members, and
    /// the [`CONFIG_FILES`] beside them
    pub manifests: Vec<(String, String)>,
    /// the [`POSTINSTALL_INPUTS`] there are
    pub postinstall: Vec<(String, String)>,
    /// [`install_env`]
    pub env: Vec<(String, String)>,
}

fn key_parts(i: &KeyInputs) -> Vec<(&'static str, String, String)> {
    let one = |label: &'static str, text: &str| (label, String::new(), text.to_string());
    let mut v = vec![
        one("schema", &SCHEMA.to_string()),
        one("repo", &i.repo),
        one("os", &i.os_arch),
        one("workdir", &i.workdir),
        one("command", &i.command),
        one("node", &i.node),
        one("pm", &i.pm_version),
    ];
    for (label, list) in [
        ("locks", &i.locks),
        ("manifests", &i.manifests),
        ("postinstall", &i.postinstall),
        ("env", &i.env),
    ] {
        v.extend(
            list.iter()
                .map(|(n, d)| (label, n.clone(), format!("{n}={d}"))),
        );
    }
    v
}

pub fn key(i: &KeyInputs) -> String {
    bc::digest_parts(&key_parts(i))
}

/// The scope of an entry: the repository and OS of the run (`repo`), the
/// directory, the command, node and the variables, as a digest. The entries
/// of one scope differ by lock file, manifests, the manager's version or the
/// inputs of the lifecycle scripts: they are generations, and only the
/// newest few are of use.
pub fn scope_of(repo: &str, i: &KeyInputs) -> String {
    let env: Vec<String> = i.env.iter().map(|(k, v)| format!("{k}={v}")).collect();
    bc::digest_parts(&[
        ("repo", String::new(), repo.to_string()),
        ("os", String::new(), i.os_arch.clone()),
        ("workdir", String::new(), i.workdir.clone()),
        ("command", String::new(), i.command.clone()),
        ("node", String::new(), i.node.clone()),
        ("env", String::new(), env.join("\n")),
    ])
}

/// The first path whose state changed from `before` to `after` (path to
/// what is there), if one did.
pub fn first_change(
    before: &BTreeMap<String, String>,
    after: &BTreeMap<String, String>,
) -> Option<String> {
    before
        .keys()
        .chain(after.keys())
        .find(|k| before.get(*k) != after.get(*k))
        .cloned()
}

/// What an entry records of its key (see [`crate::build_cache::INPUTS`]):
/// the digest of each part, never its text.
pub fn inputs_record(i: &KeyInputs, scope: Option<&str>) -> Value {
    bc::record_parts(&key_parts(i), SCHEMA, scope, |label| label)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(s: &str) -> Option<String> {
        parse_install_command(s).map(|i| i.command())
    }

    #[test]
    fn plain_installs_are_recognised_in_one_spelling() {
        assert_eq!(cmd("npm ci").as_deref(), Some("npm ci"));
        assert_eq!(cmd("  npm   clean-install  ").as_deref(), Some("npm ci"));
        assert_eq!(
            cmd("pnpm install --frozen-lockfile").as_deref(),
            Some("pnpm install --frozen-lockfile")
        );
        assert_eq!(
            cmd("pnpm i --frozen-lockfile").as_deref(),
            Some("pnpm install --frozen-lockfile")
        );
        assert_eq!(
            cmd("yarn install --frozen-lockfile").as_deref(),
            Some("yarn install --frozen-lockfile")
        );
        assert_eq!(
            cmd("yarn --frozen-lockfile").as_deref(),
            Some("yarn install --frozen-lockfile")
        );
        assert_eq!(
            cmd("yarn install --immutable").as_deref(),
            Some("yarn install --frozen-lockfile")
        );
        assert_eq!(
            cmd("bun install --frozen-lockfile").as_deref(),
            Some("bun install --frozen-lockfile")
        );
        assert_eq!(
            cmd("bun i --frozen-lockfile").as_deref(),
            Some("bun install --frozen-lockfile")
        );
    }

    #[test]
    fn comments_and_blank_lines_are_not_commands() {
        assert_eq!(
            cmd("# install\n\nnpm ci --no-audit\n  # done\n").as_deref(),
            Some("npm ci")
        );
        assert_eq!(cmd(""), None);
        assert_eq!(cmd("# nothing\n"), None);
    }

    #[test]
    fn anything_but_one_plain_command_is_not_an_install() {
        for s in [
            "npm ci && npm test",
            "npm ci || true",
            "npm ci; npm test",
            "npm ci | tee log",
            "npm ci > log",
            "npm ci < /dev/null",
            "npm ci $(echo --omit=dev)",
            "npm ci `echo x`",
            "npm ci &",
            "npm ci --omit=\"dev\"",
            "npm ci --omit='dev'",
            "npm ci --omit=$OMIT",
            "npm ci\nnpm test",
            "NODE_ENV=production npm ci",
            "cd web && npm ci",
            "npm install",
            "npm i",
            "npm ci extra",
            "npm",
            "pnpm install",
            "pnpm install --frozen-lockfile --filter web",
            "pnpm add --frozen-lockfile left-pad",
            "yarn",
            "yarn install",
            "yarn test --frozen-lockfile",
            "yarn add left-pad --frozen-lockfile",
            "bun install",
            "bun add --frozen-lockfile x",
            "bun run --frozen-lockfile",
            "npx npm ci",
        ] {
            assert_eq!(cmd(s), None, "{s}");
        }
    }

    #[test]
    fn npm_flags() {
        // what only prints or fetches differently is not in the command
        assert_eq!(
            cmd("npm ci --prefer-offline --no-audit --no-fund --no-progress --silent -s --quiet -q --loglevel=error").as_deref(),
            Some("npm ci")
        );
        assert_eq!(
            cmd("npm ci --production --ignore-scripts --legacy-peer-deps --workspaces").as_deref(),
            Some("npm ci --ignore-scripts --legacy-peer-deps --production --workspaces")
        );
        assert_eq!(
            cmd("npm ci --omit=dev --omit=optional --omit=peer --omit=dev").as_deref(),
            Some("npm ci --omit=dev --omit=optional --omit=peer")
        );
        assert_eq!(
            cmd("npm ci --include=prod --include=dev --include=optional --include=peer").as_deref(),
            Some("npm ci --include=dev --include=optional --include=peer --include=prod")
        );
        assert_eq!(
            cmd("npm ci -w web --workspace api --workspace=@s/lib").as_deref(),
            Some("npm ci --workspace=@s/lib --workspace=api --workspace=web")
        );
        for s in [
            "npm ci --omit=all",
            "npm ci --omit=",
            "npm ci --include=x",
            "npm ci --workspace=",
            "npm ci --loglevel=",
            "npm ci --loglevel",
            "npm ci -w",
            "npm ci -w --omit=dev",
            "npm ci --frozen-lockfile",
            "npm ci --omitx=dev",
        ] {
            assert_eq!(cmd(s), None, "{s}");
        }
    }

    #[test]
    fn pnpm_flags() {
        assert_eq!(
            cmd("pnpm i --frozen-lockfile --prefer-offline --silent -s --reporter=silent --loglevel=warn").as_deref(),
            Some("pnpm install --frozen-lockfile")
        );
        for s in ["--prod", "-P", "--production"] {
            assert_eq!(
                cmd(&format!("pnpm i --frozen-lockfile {s}")).as_deref(),
                Some("pnpm install --frozen-lockfile --prod")
            );
        }
        for s in ["--dev", "-D"] {
            assert_eq!(
                cmd(&format!("pnpm i --frozen-lockfile {s}")).as_deref(),
                Some("pnpm install --frozen-lockfile --dev")
            );
        }
        assert_eq!(
            cmd("pnpm i --frozen-lockfile --no-optional --ignore-scripts").as_deref(),
            Some("pnpm install --frozen-lockfile --ignore-scripts --no-optional")
        );
        assert_eq!(cmd("pnpm i --frozen-lockfile --reporter="), None);
        assert_eq!(cmd("pnpm i --frozen-lockfile --omit=dev"), None);
    }

    #[test]
    fn yarn_flags() {
        assert_eq!(
            cmd("yarn install --frozen-lockfile --prefer-offline --silent -s --non-interactive --no-progress").as_deref(),
            Some("yarn install --frozen-lockfile")
        );
        assert_eq!(
            cmd("yarn --immutable --production --ignore-scripts --ignore-optional --ignore-engines").as_deref(),
            Some("yarn install --frozen-lockfile --ignore-engines --ignore-optional --ignore-scripts --production")
        );
        assert_eq!(cmd("yarn --frozen-lockfile --check-files"), None);
    }

    #[test]
    fn bun_flags() {
        assert_eq!(
            cmd("bun install --frozen-lockfile --silent --no-progress --no-summary").as_deref(),
            Some("bun install --frozen-lockfile")
        );
        for s in ["--production", "-p"] {
            assert_eq!(
                cmd(&format!("bun i --frozen-lockfile {s}")).as_deref(),
                Some("bun install --frozen-lockfile --production")
            );
        }
        assert_eq!(
            cmd("bun i --frozen-lockfile --ignore-scripts").as_deref(),
            Some("bun install --frozen-lockfile --ignore-scripts")
        );
        assert_eq!(cmd("bun i --frozen-lockfile --verbose"), None);
    }

    #[test]
    fn the_install_knows_its_manager_and_whether_it_runs_scripts() {
        let i = parse_install_command("npm ci --ignore-scripts").unwrap();
        assert_eq!(i.pm, Pm::Npm);
        assert!(i.ignores_scripts());
        assert!(!parse_install_command("npm ci").unwrap().ignores_scripts());
        let pms = ["pnpm", "yarn", "bun"].map(|p| {
            parse_install_command(&format!("{p} install --frozen-lockfile"))
                .unwrap()
                .pm
        });
        assert_eq!(pms, [Pm::Pnpm, Pm::Yarn, Pm::Bun]);
    }

    #[test]
    fn each_manager_has_its_program_and_lock_files() {
        let all = [Pm::Npm, Pm::Pnpm, Pm::Yarn, Pm::Bun];
        assert_eq!(all.map(Pm::program), ["npm", "pnpm", "yarn", "bun"]);
        assert_eq!(
            Pm::Npm.lockfiles(),
            &["package-lock.json", "npm-shrinkwrap.json"]
        );
        assert_eq!(Pm::Pnpm.lockfiles(), &["pnpm-lock.yaml"]);
        assert_eq!(Pm::Yarn.lockfiles(), &["yarn.lock"]);
        assert_eq!(Pm::Bun.lockfiles(), &["bun.lock", "bun.lockb"]);
    }

    fn scripts(entries: &[(&str, &str)]) -> String {
        let m: serde_json::Map<String, Value> = entries
            .iter()
            .map(|(k, v)| (k.to_string(), Value::String(v.to_string())))
            .collect();
        serde_json::json!({ "name": "x", "scripts": m }).to_string()
    }

    #[test]
    fn known_lifecycle_scripts_are_safe() {
        assert_eq!(lifecycle("{}"), Ok(Lifecycle::default()));
        assert_eq!(
            lifecycle(r#"{"scripts": "not an object"}"#),
            Ok(Lifecycle::default())
        );
        // scripts that an install does not run are not looked at
        assert_eq!(
            lifecycle(&scripts(&[("test", "node evil.js"), ("build", "tsc")])),
            Ok(Lifecycle::default())
        );
        for s in [
            "",
            "husky",
            "husky install",
            "npx husky install",
            "husky || true",
            "patch-package",
            "npx patch-package && husky",
        ] {
            for name in LIFECYCLE {
                assert_eq!(
                    lifecycle(&scripts(&[(name, s)])),
                    Ok(Lifecycle::default()),
                    "{name}: {s}"
                );
            }
        }
        assert_eq!(
            lifecycle(&scripts(&[(
                "postinstall",
                "patch-package && prisma generate"
            )])),
            Ok(Lifecycle { prisma: true })
        );
        assert_eq!(
            lifecycle(&scripts(&[("prepare", "npx prisma generate")])),
            Ok(Lifecycle { prisma: true })
        );
    }

    #[test]
    fn an_unknown_lifecycle_script_is_not_safe() {
        for name in LIFECYCLE {
            for s in [
                "node scripts/setup.js",
                "husky; node x.js",
                "is-ci || husky install",
                "prisma generate --schema=db/schema.prisma",
                "patch-package > out.txt",
                "husky install x",
                "npx",
            ] {
                let err = lifecycle(&scripts(&[(name, s)])).unwrap_err();
                assert!(err.contains(&format!("`{name}`")), "{err}");
                assert!(err.contains(s), "{err}");
            }
        }
        // `npx` is taken off only in front of a command
        assert!(lifecycle(&scripts(&[("prepare", "npx husky")])).is_ok());
        // only a text is a script
        let err = lifecycle(r#"{"scripts": {"postinstall": 1}}"#).unwrap_err();
        assert!(err.contains("`postinstall`"), "{err}");
        let err = lifecycle(r#"{"scripts": {"postinstall": null}}"#).unwrap_err();
        assert!(err.contains("null"), "{err}");
        assert!(lifecycle("{").unwrap_err().starts_with("package.json: "));
    }

    #[test]
    fn only_the_default_prisma_client_stays_in_node_modules() {
        let client = "generator client {\n  provider = \"prisma-client-js\"\n}\n";
        let plain = format!("datasource db {{\n  provider = \"sqlite\"\n  output = 1\n}}\n\n{client}model m {{\n  output = 1\n}}\n");
        assert!(!prisma_writes_outside(&plain));
        assert!(!prisma_writes_outside(&format!("{client}{client}")));
        assert!(!prisma_writes_outside(""));
        // a client with an output of its own
        assert!(prisma_writes_outside(
            "generator client {\n  provider = \"prisma-client-js\"\n  output   = \"../src/generated\"\n}\n"
        ));
        assert!(prisma_writes_outside(
            "generator\tc {\nprovider=\"prisma-client-js\"\noutput=\"x\"\n}"
        ));
        // another generator, whatever its output
        assert!(prisma_writes_outside(&format!(
            "{client}generator zod {{\n  provider = \"zod-prisma-types\"\n}}\n"
        )));
        assert!(prisma_writes_outside(
            "generator c {\n  provider = \"prisma-client\"\n}\n"
        ));
        assert!(prisma_writes_outside("generator c {\n}\n"));
        // not an assignment
        assert!(!prisma_writes_outside(
            "generator c {\n  provider = \"prisma-client-js\"\n  outputs x\n}\n"
        ));
        // a block that does not end
        assert!(prisma_writes_outside(
            "generator c {\n  provider = \"prisma-client-js\"\n"
        ));
    }

    #[test]
    fn a_dependency_of_the_checkout_is_seen() {
        for section in [
            "dependencies",
            "devDependencies",
            "optionalDependencies",
            "peerDependencies",
        ] {
            for spec in [
                "file:../shared",
                "link:../x",
                "portal:../y",
                "./a",
                "../b",
                "/abs",
                "~/h",
            ] {
                let pkg = serde_json::json!({ section: { "a": "^1.0.0", "s": spec } }).to_string();
                assert_eq!(
                    local_dependency(&pkg),
                    Some(format!("its dependency s is {spec}, not a package")),
                    "{section}"
                );
            }
        }
        assert_eq!(
            local_dependency(
                r#"{"dependenciesMeta": {"a": {"optional": true}, "s": {"injected": true}}}"#
            ),
            Some("its dependency s is injected".into())
        );
        for (field, pkg) in [
            (
                "overrides",
                r#"{"overrides": {"a": "1", "b": {"c": "file:./vendor/c"}}}"#,
            ),
            ("resolutions", r#"{"resolutions": {"x": "link:../x"}}"#),
            (
                "pnpm.overrides",
                r#"{"pnpm": {"overrides": {"x": "../x"}}}"#,
            ),
        ] {
            let why = local_dependency(pkg).unwrap();
            assert!(why.starts_with(&format!("its {field} name ")), "{why}");
        }
        for pkg in [
            r#"{"overrides": {"a": "1", "b": {"c": "2"}}, "resolutions": [1], "pnpm": {}}"#,
            r#"{"dependencies": {"a": "^1.0.0", "b": "npm:c@1", "w": "workspace:*", "n": 1}}"#,
            r#"{"dependencies": [], "dependenciesMeta": {"s": {"injected": false}}}"#,
            r#"{"dependenciesMeta": []}"#,
            "{}",
            "{",
        ] {
            assert_eq!(local_dependency(pkg), None, "{pkg}");
        }
    }

    #[test]
    fn configuration_that_copies_the_checkout() {
        assert_eq!(local_config("", ""), None);
        assert_eq!(
            local_config(
                "packages:\n  - a\n",
                "registry=x\n# inject-workspace-packages\n"
            ),
            None
        );
        for y in [
            "overrides:\n  x: file:../x\n",
            "overrides:\n  x: link:../x\n",
        ] {
            assert_eq!(
                local_config(y, "").as_deref(),
                Some("pnpm-workspace.yaml names a directory of the checkout")
            );
        }
        assert_eq!(
            local_config("", " inject-workspace-packages=true\n").as_deref(),
            Some(".npmrc injects the workspace packages")
        );
    }

    #[test]
    fn the_first_change_of_a_tree() {
        let m = |e: &[(&str, &str)]| -> BTreeMap<String, String> {
            e.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let before = m(&[("a", "1"), ("b", "2")]);
        assert_eq!(first_change(&before, &before), None);
        assert_eq!(
            first_change(&before, &m(&[("a", "1"), ("b", "3")])).as_deref(),
            Some("b")
        );
        assert_eq!(
            first_change(&before, &m(&[("a", "1")])).as_deref(),
            Some("b")
        );
        assert_eq!(
            first_change(&before, &m(&[("a", "1"), ("b", "2"), ("c", "0")])).as_deref(),
            Some("c")
        );
    }

    #[test]
    fn package_json_fields() {
        assert!(prisma_configured(
            r#"{"prisma": {"schema": "db/schema.prisma"}}"#
        ));
        assert!(!prisma_configured(r#"{"name": "prisma"}"#));
        assert!(!prisma_configured("{"));
        assert!(declares_workspaces(r#"{"workspaces": ["packages/*"]}"#));
        assert!(declares_workspaces(
            r#"{"workspaces": {"packages": ["a"]}}"#
        ));
        assert!(!declares_workspaces(r#"{"name": "workspaces"}"#));
        assert!(!declares_workspaces("["));
    }

    #[test]
    fn yarn_two_and_later_are_berry() {
        assert!(!yarn_berry("1.22.22"));
        assert!(!yarn_berry(" 1.0.0\n"));
        assert!(yarn_berry("2.4.3"));
        assert!(yarn_berry("4.5.0"));
        assert!(yarn_berry("x"));
        assert!(yarn_berry(""));
    }

    #[test]
    fn plain_relative_directories() {
        assert!(is_plain_rel(""));
        assert!(is_plain_rel("packages/a"));
        assert!(!is_plain_rel("../a"));
        assert!(!is_plain_rel("a/../../b"));
        assert!(!is_plain_rel("/abs"));
        assert!(!is_plain_rel("./a"));
    }

    #[test]
    fn the_variables_that_reach_an_install() {
        for n in [
            "NODE_ENV",
            "NPM_CONFIG_REGISTRY",
            "npm_config_omit",
            "Npm_Config_Production",
            "PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD",
            "CYPRESS_INSTALL_BINARY",
            "ELECTRON_SKIP_BINARY_DOWNLOAD",
            "PUPPETEER_SKIP_DOWNLOAD",
            "PUPPETEER_SKIP_CHROMIUM_DOWNLOAD",
            "HUSKY",
            "NODE_OPTIONS",
            "YARN_PRODUCTION",
            "yarn_ignore_scripts",
            "PNPM_CONFIG_NODE_LINKER",
            "pnpm_config_hoist",
            "PRISMA_CLI_BINARY_TARGETS",
        ] {
            assert!(affects_install(n), "{n}");
        }
        for n in [
            "NPM_CONFIG_PREFIX",
            "npm_config_cache",
            "NPM_CONFIG_LOGLEVEL",
            "NPM_CONFIG_PROGRESS",
            "NPM_CONFIG_FUND",
            "NPM_CONFIG_AUDIT",
            "NPM_CONFIG_UPDATE_NOTIFIER",
            "PATH",
            "HOME",
            "node_env",
            "NPM_TOKEN",
            "PNPM_HOME",
            "prisma_x",
        ] {
            assert!(!affects_install(n), "{n}");
        }
    }

    #[test]
    fn the_install_environment_is_sorted_with_the_places_named() {
        let env = install_env(
            [
                ("PATH", "/x"),
                ("NODE_ENV", "development"),
                ("NPM_CONFIG_USERCONFIG", "/ws/a/.npmrc:/tools/b"),
                ("HUSKY", "0"),
                ("NODE_ENV", "test"),
            ],
            &[
                ("/ws/a", "<workspace>"),
                ("/tools", "<tools>"),
                ("", "<none>"),
            ],
        );
        assert_eq!(
            env,
            vec![
                ("HUSKY".to_string(), "0".to_string()),
                ("NODE_ENV".to_string(), "test".to_string()),
                (
                    "NPM_CONFIG_USERCONFIG".to_string(),
                    "<workspace>/.npmrc:<tools>/b".to_string()
                ),
            ]
        );
    }

    fn inputs() -> KeyInputs {
        KeyInputs {
            repo: "github:o/r-linux".into(),
            os_arch: "linux-x86_64".into(),
            workdir: "web".into(),
            command: "npm ci".into(),
            node: "v22.1.0".into(),
            pm_version: "10.5.0".into(),
            locks: vec![("package-lock.json".into(), "aa".into())],
            manifests: vec![("package.json".into(), "bb".into())],
            postinstall: vec![("patches".into(), "cc".into())],
            env: vec![("NODE_ENV".into(), "test".into())],
        }
    }

    #[test]
    fn every_part_of_the_key_counts() {
        let base = inputs();
        let k = key(&base);
        assert_eq!(k.len(), 64);
        assert!(bc::is_entry_name(&k));
        assert_eq!(key(&inputs()), k);
        let changes: [fn(&mut KeyInputs); 14] = [
            |i| i.repo = "github:o/other-linux".into(),
            |i| i.os_arch = "macos-aarch64".into(),
            |i| i.workdir = "api".into(),
            |i| i.command = "npm ci --omit=dev".into(),
            |i| i.node = "v20.0.0".into(),
            |i| i.pm_version = "10.6.0".into(),
            |i| i.locks[0].1 = "ab".into(),
            |i| i.locks[0].0 = "npm-shrinkwrap.json".into(),
            |i| i.manifests[0].1 = "bc".into(),
            |i| i.manifests.push((".npmrc".into(), "x".into())),
            |i| i.postinstall[0].1 = "cd".into(),
            |i| i.postinstall.clear(),
            |i| i.env[0].1 = "production".into(),
            |i| i.env.clear(),
        ];
        for (n, change) in changes.iter().enumerate() {
            let mut i = inputs();
            change(&mut i);
            assert_ne!(key(&i), k, "change {n}");
        }
    }

    #[test]
    fn the_scope_leaves_the_generations_out() {
        let base = inputs();
        let s = scope_of("r", &base);
        assert_eq!(s.len(), 64);
        let same: [fn(&mut KeyInputs); 4] = [
            |i| i.pm_version = "11".into(),
            |i| i.locks[0].1 = "x".into(),
            |i| i.manifests[0].1 = "x".into(),
            |i| i.postinstall[0].1 = "x".into(),
        ];
        for (n, change) in same.iter().enumerate() {
            let mut i = inputs();
            change(&mut i);
            assert_eq!(scope_of("r", &i), s, "change {n}");
        }
        let other: [fn(&mut KeyInputs); 5] = [
            |i| i.os_arch = "x".into(),
            |i| i.workdir = "x".into(),
            |i| i.command = "x".into(),
            |i| i.node = "x".into(),
            |i| i.env[0].1 = "x".into(),
        ];
        for (n, change) in other.iter().enumerate() {
            let mut i = inputs();
            change(&mut i);
            assert_ne!(scope_of("r", &i), s, "change {n}");
        }
        assert_ne!(scope_of("other", &base), s);
    }

    #[test]
    fn the_record_holds_digests_not_texts() {
        let r = inputs_record(&inputs(), Some("sc"));
        assert_eq!(r["scope"], "sc");
        assert_eq!(r["key_schema"], SCHEMA);
        let parts = &r["parts"];
        for p in ["schema", "repo", "os", "workdir", "command", "node", "pm"] {
            assert_eq!(parts[p].as_str().map(str::len), Some(64), "{p}");
        }
        assert!(parts["locks"]["package-lock.json"].is_string());
        assert!(parts["manifests"]["package.json"].is_string());
        assert!(parts["postinstall"]["patches"].is_string());
        assert!(parts["env"]["NODE_ENV"].is_string());
        assert!(!r.to_string().contains("test"), "{r}");
        assert!(inputs_record(&inputs(), None)["scope"].is_null());
    }
}
