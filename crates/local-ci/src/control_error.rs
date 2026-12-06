//! What a failed control command (docker) may say of itself in an error.
//!
//! Its stderr is not shown whole: a daemon can echo a credential, a registry
//! challenge or a value the command was given. Only the first few lines that
//! hold no credential word are kept, each cut short, and a value the command
//! was given is hidden where it stands; the rest is withheld.

/// How many lines of the stderr are kept at most.
const MAX_LINES: usize = 3;
/// How many characters of a line are kept.
const MAX_LINE_CHARS: usize = 200;
/// A value the command was given is looked for in the output only from this
/// length on: a shorter one would hide every letter it holds.
const MIN_SECRET_LEN: usize = 4;
/// A line that holds one of these (any case) is withheld.
const SENSITIVE: &[&str] = &[
    "password",
    "passwd",
    "token",
    "auth",
    "secret",
    "credential",
    "bearer",
    "api-key",
    "api_key",
    "apikey",
];
/// What stands for a value the command was given.
const HIDDEN: &str = "***";

/// The lines of `stderr` that may be told: the first [`MAX_LINES`] that hold
/// no [`SENSITIVE`] word and no `://user@host` (a URL with credentials), with
/// each of `values` (what the command was given as environment) hidden, as
/// one text with ` | ` between them; `None` when no line is left. Says when
/// a line was withheld.
pub(crate) fn safe_excerpt(stderr: &[u8], values: &[String]) -> Option<String> {
    let text = String::from_utf8_lossy(stderr);
    let mut kept: Vec<String> = Vec::new();
    let mut withheld = false;
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let lower = line.to_lowercase();
        let sensitive = SENSITIVE.iter().any(|w| lower.contains(w)) || has_url_credentials(line);
        if sensitive {
            withheld = true;
        } else if kept.len() < MAX_LINES {
            let mut shown = line.to_string();
            for v in values
                .iter()
                .filter(|v| v.chars().count() >= MIN_SECRET_LEN)
            {
                shown = shown.replace(v.as_str(), HIDDEN);
            }
            kept.push(shown.chars().take(MAX_LINE_CHARS).collect());
        }
    }
    if kept.is_empty() {
        return None;
    }
    let mut out = kept.join(" | ");
    if withheld {
        out.push_str(" (some output withheld)");
    }
    Some(out)
}

/// `scheme://user:pass@host`: an `@` in the first word after a `://`.
fn has_url_credentials(line: &str) -> bool {
    line.match_indices("://").any(|(at, _)| {
        line[at + 3..]
            .split(|c: char| c.is_whitespace() || c == '/')
            .next()
            .is_some_and(|authority| authority.contains('@'))
    })
}

/// The values that follow `-e` / `--env` (`K=V`, also `-eK=V` and
/// `--env=K=V`) in the arguments of a command, and the values of its own
/// environment: what its output must not repeat.
pub(crate) fn given_values<'a>(
    args: impl IntoIterator<Item = &'a str>,
    env_values: impl IntoIterator<Item = String>,
) -> Vec<String> {
    let mut values: Vec<String> = env_values.into_iter().collect();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let pair = match arg {
            "-e" | "--env" => args.next(),
            _ => arg
                .strip_prefix("--env=")
                .or_else(|| arg.strip_prefix("-e").filter(|r| r.contains('='))),
        };
        if let Some((_, value)) = pair.and_then(|p| p.split_once('=')) {
            values.push(value.to_string());
        }
    }
    values
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_lines_are_kept_and_cut_short() {
        let err = b"Error response from daemon: port is already allocated\nsecond\nthird\nfourth\n";
        assert_eq!(
            safe_excerpt(err, &[]).unwrap(),
            "Error response from daemon: port is already allocated | second | third"
        );
        let long = "x".repeat(500);
        assert_eq!(
            safe_excerpt(long.as_bytes(), &[]).unwrap().len(),
            MAX_LINE_CHARS
        );
    }

    #[test]
    fn blank_lines_are_skipped_and_nothing_is_none() {
        assert_eq!(safe_excerpt(b"\n  \na\n\nb", &[]).unwrap(), "a | b");
        assert_eq!(safe_excerpt(b"", &[]), None);
        assert_eq!(safe_excerpt(b" \n\t\n", &[]), None);
    }

    #[test]
    fn a_line_with_a_sensitive_word_is_withheld_in_any_case() {
        for word in SENSITIVE {
            let line = format!("before {} after", word.to_uppercase());
            let err = format!("keep\n{line}\n");
            let said = safe_excerpt(err.as_bytes(), &[]).unwrap();
            assert_eq!(said, "keep (some output withheld)", "{word}");
        }
        assert_eq!(
            safe_excerpt(b"Authorization: Bearer abc\n--password x", &[]),
            None
        );
    }

    #[test]
    fn a_withheld_line_does_not_use_up_a_place() {
        let err = b"a\ntoken 1\nb\ntoken 2\nc\nd\n";
        assert_eq!(
            safe_excerpt(err, &[]).unwrap(),
            "a | b | c (some output withheld)"
        );
    }

    #[test]
    fn a_value_the_command_was_given_is_hidden_where_it_stands() {
        let values = vec!["hunter22".to_string(), "ab".to_string(), "5432".to_string()];
        let err = b"bad value hunter22 here\nab is fine\n\
                    Bind for 127.0.0.1:5432 failed: port is already allocated\n";
        assert_eq!(
            safe_excerpt(err, &values).unwrap(),
            "bad value *** here | ab is fine | Bind for 127.0.0.1:*** failed: port is already allocated"
        );
        // exactly the minimum length is hidden, one less is not
        let edge = vec!["abcd".to_string()];
        assert_eq!(safe_excerpt(b"has abcd", &edge).unwrap(), "has ***");
        let short = vec!["abc".to_string()];
        assert_eq!(safe_excerpt(b"has abc", &short).unwrap(), "has abc");
    }

    #[test]
    fn a_line_with_a_url_with_credentials_is_withheld() {
        for line in [
            "pull https://user:pw@registry.example/v2/ failed",
            "x http://me@host",
            "a://b/c ok://u@h",
        ] {
            assert_eq!(safe_excerpt(line.as_bytes(), &[]), None, "{line}");
        }
        for line in [
            "get https://registry.example/v2/ failed",
            "mail me@host.example",
            "path a://b/c@d",
            "no scheme",
        ] {
            assert_eq!(
                safe_excerpt(line.as_bytes(), &[]).as_deref(),
                Some(line),
                "{line}"
            );
        }
    }

    #[test]
    fn invalid_utf8_is_read_lossily() {
        assert_eq!(
            safe_excerpt(b"bad \xff byte", &[]).unwrap(),
            "bad \u{fffd} byte"
        );
    }

    #[test]
    fn the_values_of_environment_arguments_are_found() {
        let args = [
            "run",
            "-e",
            "A=one",
            "--env",
            "B=two",
            "--env=C=three",
            "-eD=four",
            "-e",
            "NOEQUALS",
            "-eNOEQ",
            "--name",
            "X=not",
            "-d",
        ];
        let got = given_values(args, vec!["envval".to_string()]);
        assert_eq!(got, ["envval", "one", "two", "three", "four"]);
        assert_eq!(given_values(["-e"], Vec::new()), Vec::<String>::new());
    }
}
