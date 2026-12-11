//! What a run is given that GitHub takes from the repository's settings or
//! from a manual dispatch: `vars`, `inputs`, `secrets`, and whether the run
//! is a `workflow_dispatch`. Given on the command line (`--var`, `--input`,
//! `--secrets-file`, `--event workflow_dispatch`) and held in memory only:
//! nothing here is written to a plan, a result or a log. Secret values are
//! masked wherever a step's output is kept (see [`crate::workflow_commands`]).

use anyhow::{bail, Result};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// The longest secrets file read.
pub const MAX_SECRETS_FILE: u64 = 1024 * 1024;

#[derive(Clone, Default, Debug)]
pub struct RunFacts {
    /// `vars.<NAME>`.
    pub vars: BTreeMap<String, String>,
    /// `inputs.<name>` (and `github.event.inputs`) of a `workflow_dispatch`.
    pub inputs: BTreeMap<String, String>,
    pub secrets: Secrets,
    /// Run the workflows a manual dispatch would run, as `workflow_dispatch`,
    /// instead of those of a push or pull request.
    pub dispatch: bool,
}

/// Secret values by name. Names are compared without regard to case, as on
/// GitHub; `Debug` shows the names only.
#[derive(Clone, Default)]
pub struct Secrets(BTreeMap<String, String>);

impl std::fmt::Debug for Secrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Secrets").field(&self.names()).finish()
    }
}

impl Secrets {
    /// Add `name` (upper-cased). A name must be a plain identifier and may not
    /// start with `GITHUB_`, as on GitHub.
    pub fn insert(&mut self, name: &str, value: String) -> Result<()> {
        if !is_name(name) {
            bail!("secret name `{name}` is not a name (letters, digits and _)");
        }
        let upper = name.to_ascii_uppercase();
        if upper.starts_with("GITHUB_") {
            bail!("secret name `{name}` may not start with GITHUB_");
        }
        self.0.insert(upper, value);
        Ok(())
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(&name.to_ascii_uppercase()).map(String::as_str)
    }

    pub fn names(&self) -> Vec<&str> {
        self.0.keys().map(String::as_str).collect()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// What to mask: every value, and each line of a value with line breaks
    /// (a log is read line by line).
    pub fn masks(&self) -> Vec<String> {
        let mut out = Vec::new();
        for v in self.0.values() {
            out.push(v.clone());
            if v.contains('\n') {
                out.extend(
                    v.lines()
                        .map(|l| l.trim_end_matches('\r').to_string())
                        .filter(|l| !l.trim().is_empty()),
                );
            }
        }
        out
    }

    /// Read a dotenv-style file (see [`parse_dotenv`]).
    pub fn from_dotenv(text: &str) -> Result<Self> {
        let mut s = Secrets::default();
        for (k, v) in parse_dotenv(text)? {
            s.insert(&k, v)?;
        }
        Ok(s)
    }
}

fn is_name(s: &str) -> bool {
    let mut chars = s.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// `KEY=VALUE` (of `--var` and `--input`). The key must be a name (`-` is
/// allowed, as in input names).
pub fn parse_assignment(s: &str) -> Result<(String, String)> {
    let Some((k, v)) = s.split_once('=') else {
        bail!("`{s}` is not KEY=VALUE");
    };
    let k = k.trim();
    if !is_name(&k.replace('-', "_")) {
        bail!("`{k}` is not a name");
    }
    Ok((k.to_string(), v.to_string()))
}

/// The `KEY=VALUE` lines of a dotenv file: blank lines and `#` comments are
/// passed over, `export ` before a key is allowed. A value in double quotes
/// may span lines and takes `\n`, `\r`, `\t`, `\"` and `\\`; one in single
/// quotes is taken as written (also over lines); an unquoted one ends at ` #`
/// and is trimmed. An error names the line, never a value.
pub fn parse_dotenv(text: &str) -> Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    let mut lines = text.lines().enumerate();
    while let Some((at, line)) = lines.next() {
        let n = at + 1;
        let line = line.trim_start();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let Some((key, rest)) = line.split_once('=') else {
            bail!("line {n}: not KEY=VALUE");
        };
        let key = key.trim();
        if !is_name(key) {
            // not the text: it may be a part of a value
            bail!("line {n}: the text before `=` is not a name");
        }
        let rest = rest.trim_start();
        let value = match rest.chars().next() {
            Some(q @ ('"' | '\'')) => {
                let mut body = rest[1..].to_string();
                loop {
                    if let Some(end) = closing(&body, q) {
                        let tail = body[end + 1..].trim();
                        if !(tail.is_empty() || tail.starts_with('#')) {
                            bail!("line {n}: text after the closing quote");
                        }
                        body.truncate(end);
                        break;
                    }
                    let Some((_, next)) = lines.next() else {
                        bail!("line {n}: no closing quote");
                    };
                    body.push('\n');
                    body.push_str(next);
                }
                if q == '"' {
                    unescape(&body)
                } else {
                    body
                }
            }
            _ => match rest.find(" #") {
                Some(c) => rest[..c].trim_end().to_string(),
                None => rest.trim_end().to_string(),
            },
        };
        out.push((key.to_string(), value));
    }
    Ok(out)
}

/// Where the quote `q` that closes `s` is (a `"` after a backslash does not).
fn closing(s: &str, q: char) -> Option<usize> {
    let mut escaped = false;
    for (i, c) in s.char_indices() {
        if q == '"' && escaped {
            escaped = false;
            continue;
        }
        if q == '"' && c == '\\' {
            escaped = true;
            continue;
        }
        if c == q {
            return Some(i);
        }
    }
    None
}

fn unescape(s: &str) -> String {
    let mut out = String::new();
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some(o) => out.push(o),
            None => out.push('\\'),
        }
    }
    out
}

impl RunFacts {
    /// Whether the run is given anything a plan does not record (vars,
    /// inputs, secrets): its results then stand for nothing but itself.
    pub fn given(&self) -> bool {
        !self.vars.is_empty() || !self.inputs.is_empty() || !self.secrets.is_empty()
    }

    /// The `vars` and `inputs` contexts of a job of `w`, run as `event`: the
    /// inputs only for a `workflow_dispatch`, the workflow's defaults under
    /// what was given, typed as it declares them.
    pub fn contexts(&self, w: &crate::workflow::Workflow, event: &str) -> Map<String, Value> {
        let vars: Map<String, Value> = self
            .vars
            .iter()
            .map(|(k, v)| (k.clone(), Value::String(v.clone())))
            .collect();
        let mut inputs = Map::new();
        if event == "workflow_dispatch" {
            let declared = w
                .triggers
                .iter()
                .find(|t| t.event == "workflow_dispatch")
                .map(|t| t.inputs.clone())
                .unwrap_or_default();
            for d in &declared {
                let v = self.inputs.get(&d.name).unwrap_or(&d.value);
                inputs.insert(d.name.clone(), crate::expand::typed(v, &d.kind));
            }
            for (k, v) in &self.inputs {
                if !inputs.contains_key(k) {
                    inputs.insert(k.clone(), Value::String(v.clone()));
                }
            }
        }
        let mut m = Map::new();
        m.insert("vars".into(), Value::Object(vars));
        m.insert("inputs".into(), Value::Object(inputs));
        m
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_is_given_something_only_when_it_has_vars_inputs_or_secrets() {
        assert_eq!(MAX_SECRETS_FILE, 1 << 20);
        assert!(!RunFacts::default().given());
        let one = |k: &str| [(k.to_string(), "value".to_string())].into_iter().collect();
        let f = RunFacts {
            vars: one("V"),
            ..Default::default()
        };
        assert!(f.given());
        let f = RunFacts {
            inputs: one("I"),
            ..Default::default()
        };
        assert!(f.given());
        let mut f = RunFacts::default();
        f.secrets.insert("s", "value".into()).unwrap();
        assert!(f.given());
    }

    #[test]
    fn dotenv_values() {
        let text = "# c\n\nA=plain value # comment\nexport B = \"x\\ny\\t\\\"q\\\" \\\\ \\z\"\nC='lit $x\nsecond'\nD=\"multi\nline\" # after\nE=\nF='' \n";
        let got = parse_dotenv(text).unwrap();
        assert_eq!(
            got,
            vec![
                ("A".to_string(), "plain value".to_string()),
                ("B".into(), "x\ny\t\"q\" \\ z".into()),
                ("C".into(), "lit $x\nsecond".into()),
                ("D".into(), "multi\nline".into()),
                ("E".into(), "".into()),
                ("F".into(), "".into()),
            ]
        );
        assert_eq!(unescape("end\\"), "end\\");
    }

    #[test]
    fn dotenv_errors_name_the_line_and_never_the_value() {
        for (text, want) in [
            ("A=1\nnot a pair hunter2\n", "line 2: not KEY=VALUE"),
            ("1A=hunter2\n", "line 1: the text before `=` is not a name"),
            ("A=\"hunter2\n", "line 1: no closing quote"),
            (
                "A='hunter2' extra\n",
                "line 1: text after the closing quote",
            ),
        ] {
            let e = parse_dotenv(text).unwrap_err().to_string();
            assert_eq!(e, want);
            assert!(!e.contains("hunter2"));
        }
    }

    #[test]
    fn secrets_by_name_masks_and_debug() {
        let s = Secrets::from_dotenv("token=abc123\nMULTI=\"line-one\nline-two\n\"\n").unwrap();
        assert_eq!(s.get("TOKEN"), Some("abc123"));
        assert_eq!(s.get("Token"), Some("abc123"));
        assert_eq!(s.get("none"), None);
        assert_eq!(s.names(), vec!["MULTI", "TOKEN"]);
        assert!(!s.is_empty() && Secrets::default().is_empty());
        assert_eq!(
            s.masks(),
            vec!["line-one\nline-two\n", "line-one", "line-two", "abc123"]
        );
        let dbg = format!("{s:?}");
        assert_eq!(dbg, r#"Secrets(["MULTI", "TOKEN"])"#);
        assert!(Secrets::from_dotenv("GITHUB_X=1\n").is_err());
        assert!(Secrets::default().insert("a-b", "x".into()).is_err());
        assert!(Secrets::default().insert("", "x".into()).is_err());
    }

    #[test]
    fn assignments() {
        assert_eq!(
            parse_assignment("A=b=c").unwrap(),
            ("A".into(), "b=c".into())
        );
        assert_eq!(
            parse_assignment("dry-run=").unwrap(),
            ("dry-run".into(), "".into())
        );
        assert!(parse_assignment("novalue").is_err());
        assert!(parse_assignment("a b=1").is_err());
    }

    #[test]
    fn contexts_of_a_dispatch() {
        let w = crate::workflow::parse(
            "w.yml",
            "on:\n  workflow_dispatch:\n    inputs:\n      level:\n        type: number\n        default: 1\n      dry:\n        type: boolean\n        default: false\n      name: {}\njobs: {}\n",
        )
        .unwrap();
        let mut f = RunFacts::default();
        f.vars.insert("REGION".into(), "eu".into());
        f.inputs.insert("dry".into(), "true".into());
        f.inputs.insert("extra".into(), "x".into());
        let c = f.contexts(&w, "workflow_dispatch");
        assert_eq!(c["vars"], serde_json::json!({"REGION": "eu"}));
        assert_eq!(
            c["inputs"],
            serde_json::json!({"level": 1, "dry": true, "name": "", "extra": "x"})
        );
        // inputs only for a dispatch
        assert_eq!(f.contexts(&w, "push")["inputs"], serde_json::json!({}));
    }
}
