//! The workflow commands a step prints (`::error file=a.rs,line=3::message`,
//! `::group::`, `::add-mask::`, `::stop-commands::`), read from its log
//! after it ran, as GitHub reads them from the output. Pure: the caller feeds
//! the lines and writes what comes back.
//!
//! - `::error`, `::warning` and `::notice` give an [`Annotation`] (at most
//!   [`MAX_ANNOTATIONS`] per step, each message cut at [`MAX_MESSAGE`] bytes).
//! - `::group::<title>` and `::endgroup::` are counted; nothing else is done
//!   with them (a log here is plain text).
//! - `::add-mask::<value>` registers a value: from the line after the
//!   command on it is written `***`, and the command line itself becomes
//!   `::add-mask::***`. Values given up front ([`Scanner::with_masks`]: the
//!   secrets of the run, the GitHub token) are masked on every line.
//! - `::stop-commands::<token>` turns all commands off until a line
//!   `::<token>::`, as on GitHub; masking goes on.
//!
//! A command is a line that starts with `::` after any spaces. Its properties
//! and message are unescaped as GitHub does (`%25`, `%0D`, `%0A`, and in
//! properties also `%3A`, `%2C`).

use serde::{Deserialize, Serialize};

/// Annotations kept for one step; the rest are counted in
/// [`Scan::dropped_annotations`].
pub const MAX_ANNOTATIONS: usize = 50;
/// The longest annotation message kept, in bytes.
pub const MAX_MESSAGE: usize = 4096;
/// A value shorter than this is not masked (a one-letter value would hide
/// every such letter of the log).
pub const MIN_MASK_LEN: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Error,
    Warning,
    Notice,
}

impl Level {
    pub fn as_str(self) -> &'static str {
        match self {
            Level::Error => "error",
            Level::Warning => "warning",
            Level::Notice => "notice",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Annotation {
    pub level: Level,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_line: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub col: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_column: Option<u32>,
}

impl Annotation {
    /// `error src/a.rs:3: message` (the place only as far as it is known).
    pub fn display(&self) -> String {
        let mut place = String::new();
        if let Some(f) = &self.file {
            place.push_str(f);
            if let Some(l) = self.line {
                place.push_str(&format!(":{l}"));
                if let Some(c) = self.col {
                    place.push_str(&format!(":{c}"));
                }
            }
            place.push_str(": ");
        }
        let title = match &self.title {
            Some(t) => format!("{t}: "),
            None => String::new(),
        };
        format!("{} {place}{title}{}", self.level.as_str(), self.message)
    }
}

/// What the commands of one step amounted to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Scan {
    pub annotations: Vec<Annotation>,
    pub dropped_annotations: usize,
    /// `::group::` lines seen.
    pub groups: usize,
    /// The values `::add-mask::` registered (for the rest of the job).
    pub masks: Vec<String>,
}

/// Reads a log line by line. Keep one per step; give it the masks the job
/// knows so far.
#[derive(Debug, Default)]
pub struct Scanner {
    masks: Vec<String>,
    stop_token: Option<String>,
    scan: Scan,
}

fn unescape_data(s: &str) -> String {
    s.replace("%0D", "\r")
        .replace("%0A", "\n")
        .replace("%25", "%")
}

fn unescape_property(s: &str) -> String {
    s.replace("%0D", "\r")
        .replace("%0A", "\n")
        .replace("%3A", ":")
        .replace("%2C", ",")
        .replace("%25", "%")
}

fn cut(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let end = (0..=max)
        .rev()
        .find(|&i| s.is_char_boundary(i))
        .unwrap_or(0);
    format!("{}…", &s[..end])
}

/// `name`, `properties` and `message` of a command line, or `None` when the
/// line is not one.
fn command(line: &str) -> Option<(&str, &str, &str)> {
    let rest = line.trim_start().strip_prefix("::")?;
    let end = rest.find("::")?;
    let (head, message) = (&rest[..end], &rest[end + 2..]);
    let (name, props) = match head.split_once(' ') {
        Some((name, props)) => (name, props.trim()),
        None => (head, ""),
    };
    if name.is_empty() || name.contains(char::is_whitespace) {
        return None;
    }
    Some((name, props, message))
}

fn properties(props: &str) -> Vec<(String, String)> {
    props
        .split(',')
        .filter_map(|p| {
            let (k, v) = p.split_once('=')?;
            Some((k.trim().to_ascii_lowercase(), unescape_property(v.trim())))
        })
        .collect()
}

impl Scanner {
    /// A scanner that masks `masks` (values shorter than [`MIN_MASK_LEN`] are
    /// left out) on every line.
    pub fn with_masks<I: IntoIterator<Item = String>>(masks: I) -> Self {
        let mut s = Scanner::default();
        for m in masks {
            s.add_mask(m);
        }
        s
    }

    fn add_mask(&mut self, value: String) -> bool {
        // `***` is what a masked value already reads (the step's output
        // was masked while it ran)
        if value.len() < MIN_MASK_LEN || value == "***" || self.masks.contains(&value) {
            return false;
        }
        self.masks.push(value);
        // longest first: a value that holds another is masked whole
        self.masks.sort_by_key(|m| std::cmp::Reverse(m.len()));
        true
    }

    /// `text` with every registered value written `***`.
    pub fn mask(&self, text: &str) -> String {
        let mut out = text.to_string();
        for m in &self.masks {
            if out.contains(m.as_str()) {
                out = out.replace(m.as_str(), "***");
            }
        }
        out
    }

    /// Read one line (without its line ending); returns the line as it is
    /// to be written.
    pub fn line(&mut self, line: &str) -> String {
        if let Some(token) = &self.stop_token {
            if command(line).is_some_and(|(name, _, _)| name == token) {
                self.stop_token = None;
            }
            return self.mask(line);
        }
        let Some((name, props, message)) = command(line) else {
            return self.mask(line);
        };
        match name {
            "add-mask" => {
                let value = unescape_data(message);
                if self.add_mask(value.clone()) {
                    self.scan.masks.push(value);
                }
                // the value itself never reaches the log, whatever its length
                let indent = &line[..line.len() - line.trim_start().len()];
                return format!("{indent}::add-mask::***");
            }
            "stop-commands" => {
                let token = message.trim();
                if !token.is_empty() {
                    self.stop_token = Some(token.to_string());
                }
            }
            "group" => self.scan.groups += 1,
            "error" | "warning" | "notice" => {
                let level = match name {
                    "error" => Level::Error,
                    "warning" => Level::Warning,
                    _ => Level::Notice,
                };
                if self.scan.annotations.len() >= MAX_ANNOTATIONS {
                    self.scan.dropped_annotations += 1;
                } else {
                    let props = properties(props);
                    let get = |k: &str| {
                        props
                            .iter()
                            .find(|(n, _)| n == k)
                            .map(|(_, v)| self.mask(v))
                    };
                    let num = |k: &str| get(k).and_then(|v| v.parse::<u32>().ok());
                    self.scan.annotations.push(Annotation {
                        level,
                        message: cut(&self.mask(&unescape_data(message)), MAX_MESSAGE),
                        title: get("title").map(|t| cut(&t, 256)),
                        file: get("file").map(|f| cut(&f, 1024)),
                        line: num("line"),
                        end_line: num("endline"),
                        col: num("col"),
                        end_column: num("endcolumn"),
                    });
                }
            }
            _ => {}
        }
        self.mask(line)
    }

    /// What the lines read so far amounted to.
    pub fn finish(self) -> Scan {
        self.scan
    }
}

/// The step's note for its annotations: `2 errors, 1 warning: error a.rs:3: x; …`
/// (the first few in full), or `None` when there are none.
pub fn note(scan: &Scan) -> Option<String> {
    if scan.annotations.is_empty() {
        return None;
    }
    let count = |l: Level| scan.annotations.iter().filter(|a| a.level == l).count();
    let mut parts = Vec::new();
    for (l, one, many) in [
        (Level::Error, "error", "errors"),
        (Level::Warning, "warning", "warnings"),
        (Level::Notice, "notice", "notices"),
    ] {
        match count(l) {
            0 => {}
            1 => parts.push(format!("1 {one}")),
            n => parts.push(format!("{n} {many}")),
        }
    }
    let shown: Vec<String> = scan
        .annotations
        .iter()
        .take(3)
        .map(|a| cut(&a.display().replace(['\r', '\n'], " "), 300))
        .collect();
    let more = scan.annotations.len() + scan.dropped_annotations - shown.len();
    let tail = if more > 0 {
        format!("; and {more} more")
    } else {
        String::new()
    };
    Some(format!("{}: {}{tail}", parts.join(", "), shown.join("; ")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_command_line_has_a_name_without_spaces_and_its_message() {
        // a line masked while the step ran registers nothing more
        let (_, scan) = run(&["::add-mask::***", "a *** b"]);
        assert!(scan.masks.is_empty(), "{:?}", scan.masks);
        assert_eq!(command("::error::boom"), Some(("error", "", "boom")));
        assert_eq!(
            command("  ::warning file=a.rs,line=2::it::s"),
            Some(("warning", "file=a.rs,line=2", "it::s"))
        );
        assert_eq!(command("::::m"), None);
        assert_eq!(command(":: x::m"), None);
        assert_eq!(command("::a\tb::m"), None);
        assert_eq!(command("::error"), None);
        assert_eq!(command("error::m"), None);
        // cut at a character boundary, never inside one
        assert_eq!(cut("aé", 2), "a…");
        assert_eq!(cut("abc", 3), "abc");
        assert_eq!(cut("abcd", 3), "abc…");
        // a value as long as the shortest kept is masked
        let s = Scanner::with_masks(["a".repeat(MIN_MASK_LEN), "b".repeat(MIN_MASK_LEN - 1)]);
        assert_eq!(s.mask("xaaax bbx"), "x***x bbx");
    }

    fn run(lines: &[&str]) -> (Vec<String>, Scan) {
        let mut s = Scanner::default();
        let out = lines.iter().map(|l| s.line(l)).collect();
        (out, s.finish())
    }

    #[test]
    fn annotations_with_and_without_a_place() {
        let (out, scan) = run(&[
            "::error file=src/a.rs,line=3,col=7,endLine=4,endColumn=2,title=Bad::it broke%0Ahere",
            "  ::warning::careful",
            "::notice title=T%3A1%2C2::fyi 100%25",
            "plain",
        ]);
        assert_eq!(out[3], "plain");
        assert_eq!(scan.annotations.len(), 3);
        let e = &scan.annotations[0];
        assert_eq!(e.level, Level::Error);
        assert_eq!(e.message, "it broke\nhere");
        assert_eq!(e.file.as_deref(), Some("src/a.rs"));
        assert_eq!(
            (e.line, e.col, e.end_line, e.end_column),
            (Some(3), Some(7), Some(4), Some(2))
        );
        assert_eq!(e.title.as_deref(), Some("Bad"));
        assert_eq!(e.display(), "error src/a.rs:3:7: Bad: it broke\nhere");
        assert_eq!(scan.annotations[1].display(), "warning careful");
        assert_eq!(scan.annotations[2].title.as_deref(), Some("T:1,2"));
        assert_eq!(scan.annotations[2].message, "fyi 100%");
        assert_eq!(
            note(&scan).unwrap(),
            "1 error, 1 warning, 1 notice: error src/a.rs:3:7: Bad: it broke here; warning careful; notice T:1,2: fyi 100%"
        );
    }

    #[test]
    fn a_file_without_a_line_and_a_bad_number() {
        let (_, scan) = run(&["::error file=x.c,line=abc::m"]);
        assert_eq!(scan.annotations[0].line, None);
        assert_eq!(scan.annotations[0].display(), "error x.c: m");
    }

    #[test]
    fn not_commands() {
        let (out, scan) = run(&["::", ":: ::x", "::error", "a ::error::x", "::bad name::x"]);
        assert_eq!(
            out,
            vec!["::", ":: ::x", "::error", "a ::error::x", "::bad name::x"]
        );
        assert!(scan.annotations.is_empty());
        assert_eq!(note(&scan), None);
    }

    #[test]
    fn groups_are_counted_and_kept() {
        let (out, scan) = run(&["::group::Build", "x", "::endgroup::", "::group::Two"]);
        assert_eq!(out[0], "::group::Build");
        assert_eq!(scan.groups, 2);
    }

    #[test]
    fn add_mask_hides_the_value_from_the_next_line_on() {
        let (out, scan) = run(&[
            "before hunter22",
            "::add-mask::hunter22",
            "after hunter22 x",
            "  ::add-mask::a%25b%0Ac",
            "a%b",
            "c",
            "::add-mask::ab",
            "ab stays",
            "::add-mask::hunter22",
        ]);
        assert_eq!(
            out,
            vec![
                "before hunter22",
                "::add-mask::***",
                "after *** x",
                "  ::add-mask::***",
                "a%b",
                "c",
                "::add-mask::***",
                "ab stays",
                "::add-mask::***",
            ]
        );
        assert_eq!(
            scan.masks,
            vec!["hunter22".to_string(), "a%b\nc".to_string()]
        );
    }

    #[test]
    fn given_masks_cover_every_line_and_the_annotations() {
        let mut s =
            Scanner::with_masks(["s3cr3t-value".to_string(), "s3cr3t".to_string(), "x".into()]);
        assert_eq!(
            s.line("use s3cr3t-value and s3cr3t and x"),
            "use *** and *** and x"
        );
        s.line("::error file=s3cr3t.rs,title=s3cr3t::leak s3cr3t-value");
        let scan = s.finish();
        assert_eq!(scan.annotations[0].message, "leak ***");
        assert_eq!(scan.annotations[0].file.as_deref(), Some("***.rs"));
        assert_eq!(scan.annotations[0].title.as_deref(), Some("***"));
        assert!(scan.masks.is_empty());
    }

    #[test]
    fn stop_commands_until_the_token() {
        let (out, scan) = run(&[
            "::stop-commands::tok123",
            "::error::ignored",
            "::add-mask::notmasked",
            "notmasked",
            "::tok123::",
            "::error::seen",
            "::stop-commands::",
            "::warning::also seen",
        ]);
        assert_eq!(out[3], "notmasked");
        assert_eq!(scan.annotations.len(), 2);
        assert_eq!(scan.annotations[0].message, "seen");
        assert!(scan.masks.is_empty());
    }

    #[test]
    fn masks_go_on_while_commands_are_stopped() {
        let mut s = Scanner::with_masks(["topsecret".to_string()]);
        s.line("::stop-commands::t0k");
        assert_eq!(s.line("topsecret"), "***");
    }

    #[test]
    fn caps_on_count_and_length() {
        let mut s = Scanner::default();
        let long = "é".repeat(MAX_MESSAGE);
        for _ in 0..MAX_ANNOTATIONS + 2 {
            s.line(&format!("::error::{long}"));
        }
        let scan = s.finish();
        assert_eq!(scan.annotations.len(), MAX_ANNOTATIONS);
        assert_eq!(scan.dropped_annotations, 2);
        assert!(scan.annotations[0].message.len() <= MAX_MESSAGE + "…".len());
        assert!(scan.annotations[0].message.ends_with('…'));
        let n = note(&scan).unwrap();
        assert!(n.starts_with("50 errors: "), "{n}");
        assert!(
            n.ends_with(&format!("; and {} more", MAX_ANNOTATIONS + 2 - 3)),
            "{n}"
        );
        assert_eq!(cut("abc", 3), "abc");
    }
}
