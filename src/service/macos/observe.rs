//! Adapter for the tab-indented launchctl print layout observed on Apple
//! daemons and agents (2026-11-14) and on a belt LaunchAgent under macOS 27
//! (2026-11-24). Human output is not an API, so it is strict about what belt
//! relies on (the identity fields, the argument and environment blocks, the
//! brace and indentation structure) and tolerant of what it does not use: an
//! unknown scalar field or an unknown nested block is skipped, so a field a
//! new macOS prints cannot break cancel, wait, retry or doctor. This is
//! observation under trusted same-UID/root, not atomic removal.
use super::policy::{Mode, Plan};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const LIMIT: usize = 64 * 1024;
#[derive(PartialEq, Eq)]
pub struct Observed {
    target: String,
    fields: BTreeMap<String, String>,
    arguments: Vec<String>,
    environment: BTreeMap<String, String>,
    defaults: BTreeMap<String, String>,
    inherited: BTreeMap<String, String>,
}
fn value(s: &str) -> Result<&str, &'static str> {
    if !super::policy::observable(s) {
        return Err("ambiguous value");
    }
    Ok(s)
}
/// The scalar fields belt reads. Every other scalar is skipped unread.
fn scalar(key: &str) -> bool {
    matches!(
        key,
        "path" | "state" | "program" | "domain" | "username" | "working directory" | "pid" | "asid"
    )
}
fn block_name(key: &str) -> bool {
    matches!(
        key,
        "arguments" | "environment" | "default environment" | "inherited environment"
    )
}
/// Skip the body of an unknown block whose opening line (`key = {`) was just
/// read at the top level. Only the brace and tab structure is checked: a line
/// of a block opened at depth `d` has `d + 1` tabs and its closer has `d`.
/// Closers are `}` for `{` blocks and `]` for `[` blocks; a `[` block may also
/// close inline on an element line (`0 = \t\t\t\t]`, as macOS prints `LWCR`),
/// where the tabs before the `]` must be exactly the closer's depth.
fn skip_block<'a>(lines: &mut impl Iterator<Item = &'a str>) -> Result<(), &'static str> {
    let mut stack: Vec<u8> = vec![b'}'];
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let tabs = line.bytes().take_while(|b| *b == b'\t').count();
        let body = &line[tabs..];
        if body.is_empty() {
            return Err("block indent");
        }
        if body == "}" || body == "]" {
            if tabs != stack.len() || stack.last() != Some(&body.as_bytes()[0]) {
                return Err("block indent");
            }
            stack.pop();
            if stack.is_empty() {
                return Ok(());
            }
            continue;
        }
        if tabs != stack.len() + 1 {
            return Err("block indent");
        }
        if body.ends_with(" = {") || body.ends_with(" => {") {
            stack.push(b'}');
            if stack.len() > 16 {
                return Err("block depth");
            }
        } else if body.ends_with(" = [") || body.ends_with(" => [") {
            stack.push(b']');
            if stack.len() > 16 {
                return Err("block depth");
            }
        } else if stack.last() == Some(&b']') && closes_inline(body, stack.len()) {
            // The bottom `}` is never popped here, so the stack stays non-empty.
            stack.pop();
        }
    }
    Err("truncated block")
}
/// Whether `body` ends an element line with the `]` of the innermost `[`
/// block, which has `depth` open blocks: exactly `depth` tabs precede the `]`.
fn closes_inline(body: &str, depth: usize) -> bool {
    body.strip_suffix(']')
        .and_then(|prefix| prefix.strip_suffix("\t".repeat(depth).as_str()))
        .is_some_and(|rest| !rest.ends_with('\t'))
}
impl Observed {
    pub fn running_pid(&self) -> Result<u32, &'static str> {
        if self.fields.get("state").map(String::as_str) != Some("running") {
            return Err("service is not running");
        }
        let text = self.fields.get("pid").ok_or("missing running pid")?;
        let pid = text.parse::<u32>().map_err(|_| "invalid running pid")?;
        if pid <= 1 || i32::try_from(pid).is_err() || pid.to_string() != *text {
            return Err("invalid running pid");
        }
        Ok(pid)
    }

    pub fn username(&self) -> Option<&str> {
        self.fields.get("username").map(String::as_str)
    }
    pub fn verify(
        &self,
        plan: &Plan,
        path: &Path,
        resolved: Option<(&str, u32)>,
    ) -> Result<(), &'static str> {
        let field = |key| self.fields.get(key).map(String::as_str);
        if self.target != plan.service_target()
            || field("path") != path.to_str()
            || field("program") != plan.executable().to_str()
            || self.arguments != plan.arguments()
        {
            return Err("loaded identity mismatch");
        }
        let domain = plan.service_target().rsplit_once('/').unwrap().0.to_owned();
        let observed_domain = field("domain").ok_or("missing domain")?;
        if domain.starts_with("gui/") {
            let asid = observed_domain
                .strip_prefix(&format!("{domain} ["))
                .and_then(|s| s.strip_suffix(']'))
                .ok_or("loaded domain mismatch")?;
            let number = asid.parse::<u32>().map_err(|_| "loaded domain mismatch")?;
            if number == 0 || number.to_string() != asid || field("asid") != Some(asid) {
                return Err("loaded domain mismatch");
            }
        } else if observed_domain != domain {
            return Err("loaded domain mismatch");
        }
        match plan.mode() {
            Mode::User { uid } => {
                if let Some(name) = self.username() {
                    if resolved != Some((name, *uid)) {
                        return Err("loaded user mismatch");
                    }
                }
            }
            Mode::SystemUser { uid, username } => {
                if self.username() != Some(username) || resolved != Some((username.as_str(), *uid))
                {
                    return Err("loaded user mismatch");
                }
            }
        }
        if let Some(cwd) = field("working directory") {
            if Some(cwd) != plan.working_directory().to_str() {
                return Err("loaded directory mismatch");
            }
        }
        // Provenance matters: a job-defined hook is not an OS-inherited key.
        // These exact additions were present in the observed Apple snapshots.
        for (scope, entries) in [
            ("environment", &self.environment),
            ("default", &self.defaults),
            ("inherited", &self.inherited),
        ] {
            for (key, val) in entries {
                if plan.environment().contains_key(key) {
                    continue;
                }
                let approved = match (scope, key.as_str(), val.as_str()) {
                    ("environment", "XPC_SERVICE_NAME", name) => name == plan.label(),
                    ("environment", "OSLogRateLimit", "64")
                    | ("environment", "MallocSpaceEfficient", "1")
                    | ("environment", "MallocMaxMagazines", "1")
                    | ("default", "PATH", "/usr/bin:/bin:/usr/sbin:/sbin") => true,
                    ("inherited", "SSH_AUTH_SOCK", socket) => {
                        matches!(plan.mode(), Mode::User { .. })
                            && socket
                                .strip_prefix("/var/run/com.apple.launchd.")
                                .and_then(|s| s.strip_suffix("/Listeners"))
                                .is_some_and(|token| {
                                    !token.is_empty()
                                        && token.bytes().all(|b| b.is_ascii_alphanumeric())
                                })
                    }
                    _ => false,
                };
                if !approved {
                    return Err("unapproved loaded environment");
                }
            }
        }
        for (key, expected) in plan.environment() {
            if self
                .environment
                .get(key)
                .or_else(|| self.inherited.get(key))
                .or_else(|| self.defaults.get(key))
                != Some(expected)
            {
                return Err("loaded environment mismatch");
            }
        }
        Ok(())
    }
}
pub fn parse(bytes: &[u8]) -> Result<Observed, &'static str> {
    if bytes.len() > LIMIT {
        return Err("output limit");
    }
    let text = std::str::from_utf8(bytes).map_err(|_| "invalid encoding")?;
    if !text.ends_with('\n') {
        return Err("truncated output");
    }
    let mut lines = text.split_terminator('\n');
    let target = value(
        lines
            .next()
            .ok_or("missing header")?
            .strip_suffix(" = {")
            .ok_or("header format")?,
    )?
    .to_owned();
    let mut result = Observed {
        target,
        fields: BTreeMap::new(),
        arguments: Vec::new(),
        environment: BTreeMap::new(),
        defaults: BTreeMap::new(),
        inherited: BTreeMap::new(),
    };
    let mut seen = BTreeSet::new();
    let mut ended = false;
    while let Some(line) = lines.next() {
        if line == "}" {
            ended = true;
            break;
        }
        if line.is_empty() {
            continue;
        }
        let body = line.strip_prefix('\t').ok_or("field indent")?;
        let Some((key, val)) = body.split_once(" = ") else {
            // A bare flag line (launchd prints `panic on consecutive
            // crashes (0)` for some daemons) is not a field belt reads.
            if body.starts_with(char::is_whitespace) || body.contains(['{', '}']) {
                return Err("field format");
            }
            continue;
        };
        if key.is_empty() || key.starts_with(char::is_whitespace) {
            return Err("field format");
        }
        let block = block_name(key);
        if !scalar(key) && !block {
            // Fail closed on a key that looks like one belt reads (other
            // spacing or a variant name): skipping it could hide a value.
            let squeezed = key.split_whitespace().collect::<Vec<_>>().join(" ");
            let lower = key.to_ascii_lowercase();
            if scalar(&squeezed)
                || block_name(&squeezed)
                || lower.contains("environ")
                || lower.contains("argument")
            {
                return Err("ambiguous field");
            }
            // Not used by belt: skip it, whatever it is, if its structure parses.
            if val == "{" {
                skip_block(&mut lines)?;
            }
            continue;
        }
        if !seen.insert(key.to_owned()) {
            return Err("duplicate field");
        }
        if (val == "{") != block {
            return Err("field format");
        }
        if !block {
            result.fields.insert(key.to_owned(), value(val)?.to_owned());
            continue;
        }
        let mut closed = false;
        let mut entries = BTreeSet::new();
        for item in lines.by_ref() {
            if item == "\t}" {
                closed = true;
                break;
            }
            let item = item.strip_prefix("\t\t").ok_or("block indent")?;
            match key {
                "environment" | "default environment" | "inherited environment" => {
                    let (name, val) = item.split_once(" => ").ok_or("environment format")?;
                    value(name)?;
                    if !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                        return Err("environment name");
                    }
                    if !entries.insert(name.to_owned()) {
                        return Err("duplicate entry");
                    }
                    let map = match key {
                        "environment" => &mut result.environment,
                        "default environment" => &mut result.defaults,
                        _ => &mut result.inherited,
                    };
                    map.insert(name.to_owned(), value(val)?.to_owned());
                }
                _ => result.arguments.push(value(item)?.to_owned()),
            }
        }
        if !closed {
            return Err("truncated block");
        }
    }
    if !ended || lines.next().is_some() {
        return Err("envelope format");
    }
    for required in ["path", "program", "domain"] {
        if !result.fields.contains_key(required) {
            return Err("missing identity field");
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
