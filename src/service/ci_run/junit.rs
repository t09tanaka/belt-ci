//! The result of a `ci` run as JUnit XML (`belt ci --junit <path>`): one
//! `<testsuite>` per workflow and one `<testcase>` per job, as CI services
//! and IDEs read test reports.

use std::fmt::Write as _;

/// How one job ended, as JUnit says it.
#[derive(Debug, Clone, PartialEq)]
pub enum Verdict {
    Passed,
    /// The job ran and failed: `message` names the step, `detail` is the
    /// end of its log.
    Failed {
        message: String,
        detail: String,
    },
    /// The job did not run (its `if:` was false, a job it needs failed).
    Skipped {
        message: String,
    },
    /// The job could not be checked (cancelled, no result, unsupported).
    Errored {
        message: String,
        detail: String,
    },
}

/// One job of the run.
#[derive(Debug, Clone, PartialEq)]
pub struct Case {
    /// The workflow (file) the job is in: its test suite.
    pub suite: String,
    pub name: String,
    pub secs: f64,
    pub verdict: Verdict,
}

/// `text` as XML 1.0 character data or attribute value: the five special
/// characters escaped, terminal escape sequences (colours) dropped, and
/// every other character XML 1.0 does not allow (control characters, lone
/// surrogates cannot occur in a `str`) left out.
pub fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\u{1b}' => {
                // CSI: ESC [ parameters final-byte (0x40..=0x7e); else drop ESC
                // and the one character after it.
                match chars.next() {
                    Some('[') => {
                        for next in chars.by_ref() {
                            if ('\u{40}'..='\u{7e}').contains(&next) {
                                break;
                            }
                        }
                    }
                    Some(']') => {
                        // OSC: up to BEL or ST (ESC \).
                        while let Some(next) = chars.next() {
                            if next == '\u{7}' {
                                break;
                            }
                            if next == '\u{1b}' && chars.peek() == Some(&'\\') {
                                chars.next();
                                break;
                            }
                        }
                    }
                    _ => {}
                }
            }
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\t' | '\n' | '\r' => out.push(c),
            c if allowed(c) => out.push(c),
            _ => {}
        }
    }
    out
}

/// A character XML 1.0 allows (`Char` of the specification), other than
/// the three whitespace controls handled above.
fn allowed(c: char) -> bool {
    matches!(c,
        '\u{20}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}')
}

fn secs(value: f64) -> String {
    if value.is_finite() && value > 0.0 {
        format!("{value:.3}")
    } else {
        "0.000".into()
    }
}

/// The report of `cases` under the name `name` (the run).
pub fn render(name: &str, cases: &[Case]) -> String {
    let mut suites: Vec<(&str, Vec<&Case>)> = Vec::new();
    for case in cases {
        match suites.iter_mut().find(|(suite, _)| *suite == case.suite) {
            Some((_, members)) => members.push(case),
            None => suites.push((&case.suite, vec![case])),
        }
    }
    let count =
        |cases: &[&Case], f: fn(&Verdict) -> bool| cases.iter().filter(|c| f(&c.verdict)).count();
    let failed = |v: &Verdict| matches!(v, Verdict::Failed { .. });
    let errored = |v: &Verdict| matches!(v, Verdict::Errored { .. });
    let skipped = |v: &Verdict| matches!(v, Verdict::Skipped { .. });
    let all: Vec<&Case> = cases.iter().collect();
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    let _ = writeln!(
        out,
        "<testsuites name=\"{}\" tests=\"{}\" failures=\"{}\" errors=\"{}\" skipped=\"{}\" time=\"{}\">",
        escape(name),
        all.len(),
        count(&all, failed),
        count(&all, errored),
        count(&all, skipped),
        secs(cases.iter().map(|c| c.secs.max(0.0)).sum())
    );
    for (suite, members) in &suites {
        let _ = writeln!(
            out,
            "  <testsuite name=\"{}\" tests=\"{}\" failures=\"{}\" errors=\"{}\" skipped=\"{}\" time=\"{}\">",
            escape(suite),
            members.len(),
            count(members, failed),
            count(members, errored),
            count(members, skipped),
            secs(members.iter().map(|c| c.secs.max(0.0)).sum())
        );
        for case in members {
            let open = format!(
                "    <testcase classname=\"{}\" name=\"{}\" time=\"{}\"",
                escape(suite),
                escape(&case.name),
                secs(case.secs)
            );
            match &case.verdict {
                Verdict::Passed => {
                    let _ = writeln!(out, "{open}/>");
                }
                Verdict::Skipped { message } => {
                    let _ = writeln!(
                        out,
                        "{open}>\n      <skipped message=\"{}\"/>\n    </testcase>",
                        escape(message)
                    );
                }
                Verdict::Failed { message, detail } | Verdict::Errored { message, detail } => {
                    let tag = if failed(&case.verdict) {
                        "failure"
                    } else {
                        "error"
                    };
                    let _ = writeln!(
                        out,
                        "{open}>\n      <{tag} message=\"{}\">{}</{tag}>\n    </testcase>",
                        escape(message),
                        escape(detail)
                    );
                }
            }
        }
        out.push_str("  </testsuite>\n");
    }
    out.push_str("</testsuites>\n");
    out
}

/// Write the report to `path`: a file beside it first (created with mode
/// 0666 under the user's umask, as any file the user writes, since a CI
/// service may read it as another user), then renamed over it, so that a
/// reader never sees half a report.
pub fn write(path: &std::path::Path, name: &str, cases: &[Case]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir.to_path_buf(),
        _ => std::path::PathBuf::from("."),
    };
    let file_name = path
        .file_name()
        .ok_or_else(|| std::io::Error::other("the report path names no file"))?;
    let temporary = dir.join(format!(
        ".{}.{}.{}.tmp",
        file_name.to_string_lossy(),
        std::process::id(),
        ulid::Ulid::new()
    ));
    let written = (|| {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o666)
            .open(&temporary)?;
        file.write_all(render(name, cases).as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written
}

/// The suite (workflow file) and job of a plan task id `<workflow>::<job>`.
pub fn split_plan_task(plan_task: &str) -> (&str, &str) {
    plan_task.split_once("::").unwrap_or(("ci", plan_task))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escaping_leaves_valid_xml_text() {
        assert_eq!(
            escape("a<b>&\"c\"'d'"),
            "a&lt;b&gt;&amp;&quot;c&quot;&apos;d&apos;"
        );
        assert_eq!(escape("\u{1b}[31mred\u{1b}[0m done"), "red done");
        assert_eq!(escape("\u{1b}]0;title\u{7}after"), "after");
        assert_eq!(
            escape("nul\u{0}bell\u{7}vt\u{b}ok\tline\n"),
            "nulbellvtok\tline\n"
        );
        assert_eq!(escape("\u{fffe}\u{ffff}é日本"), "é日本");
        assert_eq!(escape("]]>"), "]]&gt;");
    }

    #[test]
    fn the_report_counts_each_suite_and_says_why_a_job_did_not_pass() {
        let case = |suite: &str, name: &str, verdict| Case {
            suite: suite.into(),
            name: name.into(),
            secs: 1.5,
            verdict,
        };
        let cases = vec![
            case("ci.yml", "build", Verdict::Passed),
            case(
                "ci.yml",
                "test <unit>",
                Verdict::Failed {
                    message: "step \"cargo test\" exited 101".into(),
                    detail: "panicked at \u{1b}[1msrc/a.rs\u{1b}[0m & more\n".into(),
                },
            ),
            case(
                "lint.yml",
                "fmt",
                Verdict::Skipped {
                    message: "a job it needs failed".into(),
                },
            ),
            case(
                "lint.yml",
                "deny",
                Verdict::Errored {
                    message: "cancelled".into(),
                    detail: String::new(),
                },
            ),
        ];
        let xml = render("run_x", &cases);
        assert!(xml.starts_with("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"));
        assert!(xml.contains(
            "<testsuites name=\"run_x\" tests=\"4\" failures=\"1\" errors=\"1\" skipped=\"1\" time=\"6.000\">"
        ), "{xml}");
        assert!(xml.contains(
            "<testsuite name=\"ci.yml\" tests=\"2\" failures=\"1\" errors=\"0\" skipped=\"0\" time=\"3.000\">"
        ), "{xml}");
        assert!(xml.contains(
            "<testsuite name=\"lint.yml\" tests=\"2\" failures=\"0\" errors=\"1\" skipped=\"1\" time=\"3.000\">"
        ), "{xml}");
        assert!(xml.contains("name=\"test &lt;unit&gt;\""), "{xml}");
        assert!(xml.contains(
            "<failure message=\"step &quot;cargo test&quot; exited 101\">panicked at src/a.rs &amp; more\n</failure>"
        ), "{xml}");
        assert!(
            xml.contains("<skipped message=\"a job it needs failed\"/>"),
            "{xml}"
        );
        assert!(
            xml.contains("<error message=\"cancelled\"></error>"),
            "{xml}"
        );
        assert_eq!(xml.matches("<testcase ").count(), 4);
        assert_eq!(xml.matches("<testsuite ").count(), 2);
        assert!(xml.trim_end().ends_with("</testsuites>"));
        assert!(!xml.contains('\u{1b}'));
    }

    #[test]
    fn the_report_is_written_whole_where_asked() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let path = dir.path().join("report.xml");
        std::fs::write(&path, "old").unwrap();
        write(&path, "run", &[]).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("tests=\"0\""), "{text}");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        assert!(write(&dir.path().join("absent/report.xml"), "run", &[]).is_err());
        assert_eq!(split_plan_task("ci.yml::test"), ("ci.yml", "test"));
        assert_eq!(split_plan_task("odd"), ("ci", "odd"));
    }
}
