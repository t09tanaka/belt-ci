//! What a failed control command (docker) may say of itself in an error.
//!
//! Its stderr is not shown whole: a daemon can echo a credential, a registry
//! challenge or a value the command was given. Only the first few lines
//! before the first line that may hold a secret are kept, each short (a longer
//! one keeps its start and its end), and a
//! value the command was given is hidden where it stands (also in its quoted
//! or percent-encoded form); a long line with a run that looks like a secret
//! (base64, a JWT) is withheld whole, as is the rest. A secret can span lines (`token:` and its next line, a PEM
//! body), so nothing after a withheld line is shown.

/// How many lines of the stderr are kept at most.
const MAX_LINES: usize = 3;
/// A line longer than this many characters is cut down to this many, its
/// middle replaced by [`ELLIPSIS`]. The cut is made after the values the
/// command was given are hidden, so it cannot leave a piece of one behind.
const MAX_LINE_CHARS: usize = 200;
/// How many characters of a cut line are kept from its start; the rest are
/// kept from its end, where a daemon's cause usually stands.
const HEAD_CHARS: usize = 60;
const ELLIPSIS: char = '\u{2026}';
/// A value the command was given is looked for in the output only from this
/// length on: a shorter one would hide every letter it holds.
const MIN_SECRET_LEN: usize = 4;
/// A line that holds one of these (any case) is withheld, and so is all that
/// follows it.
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
    "private key",
    "private_key",
    "private-key",
    "privatekey",
    "access_key",
    "access-key",
    "accesskey",
    "pass",
    "pwd",
    "cookie",
    "session",
    "begin",
];
/// A run of characters of this kind (see [`is_opaque_char`]) longer than this
/// is taken for a secret (a JWT, a base64 blob, a key) unless it has the shape
/// of an id that is known not to be one.
const OPAQUE_RUN: usize = 20;
/// The longest container or endpoint id (a hex digest) that is not withheld.
const MAX_ID_HEX: usize = 64;
/// The prefix of the container names this tool gives.
const CONTAINER_PREFIX: &str = "local-ci-";
/// What stands for a value the command was given.
const HIDDEN: &str = "***";
const SUFFIX: &str = " (some output withheld)";

/// The lines of `stderr` that may be told: the first [`MAX_LINES`] that come
/// before any line holding a [`SENSITIVE`] word, a `://user@host` (a URL with
/// credentials) or a URL with a query, with each of `values` hidden and a line
/// over [`MAX_LINE_CHARS`] cut down, as one text with ` | ` between them;
/// `None` when no line is left. Says when output was withheld or cut.
pub(crate) fn safe_excerpt(stderr: &[u8], values: &[String]) -> Option<String> {
    let text = String::from_utf8_lossy(stderr);
    let mut kept: Vec<String> = Vec::new();
    let mut withheld = false;
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let lower = line.to_lowercase();
        if SENSITIVE.iter().any(|w| lower.contains(w))
            || has_url_credentials(line)
            || has_url_query(line)
        {
            // what follows may be the rest of a secret
            withheld = true;
            break;
        }
        if kept.len() < MAX_LINES {
            if line.chars().count() > MAX_LINE_CHARS && has_opaque_run(line) {
                // a long line may hold a secret of no known word or value
                withheld = true;
                break;
            }
            let (shown, cut) = shorten(&hide_values(line, values));
            withheld |= cut;
            kept.push(shown);
        }
    }
    if kept.is_empty() {
        return None;
    }
    let mut out = kept.join(" | ");
    if withheld {
        out.push_str(SUFFIX);
    }
    Some(out)
}

/// `line` as it is when it has at most [`MAX_LINE_CHARS`] characters, else its
/// first [`HEAD_CHARS`] and its last characters with [`ELLIPSIS`] between,
/// [`MAX_LINE_CHARS`] in all; and whether it was cut.
fn shorten(line: &str) -> (String, bool) {
    let count = line.chars().count();
    if count <= MAX_LINE_CHARS {
        return (line.to_string(), false);
    }
    let tail = MAX_LINE_CHARS - HEAD_CHARS - 1;
    let head: String = line.chars().take(HEAD_CHARS).collect();
    let end: String = line.chars().skip(count - tail).collect();
    (format!("{head}{ELLIPSIS}{end}"), true)
}

/// `line` with every stretch that any of `values` covers replaced, each
/// merged stretch (overlapping or touching ones together) by one [`HIDDEN`].
fn hide_values(line: &str, values: &[String]) -> String {
    let mut spans: Vec<(usize, usize)> = Vec::new();
    for v in values
        .iter()
        .filter(|v| v.chars().count() >= MIN_SECRET_LEN)
    {
        let mut from = 0;
        while let Some(i) = line[from..].find(v.as_str()) {
            let start = from + i;
            spans.push((start, start + v.len()));
            // step one character on, so that overlapping matches are found
            from = start + line[start..].chars().next().map_or(1, char::len_utf8);
        }
    }
    spans.sort_unstable();
    let mut out = String::new();
    let mut at = 0;
    let mut spans = spans.into_iter().peekable();
    while let Some((start, mut end)) = spans.next() {
        while let Some(&(next, next_end)) = spans.peek() {
            if next > end {
                break;
            }
            end = end.max(next_end);
            spans.next();
        }
        out.push_str(&line[at..start]);
        out.push_str(HIDDEN);
        at = end;
    }
    out.push_str(&line[at..]);
    out
}

/// `scheme://user:pass@host` (the password may hold a `/`): an `@` anywhere
/// in the word after a `://`; or a scheme-less DSN `user:pass@tcp(host)/db`
/// (a word with a `:`, then an `@` after at least one more character).
fn has_url_credentials(line: &str) -> bool {
    line.match_indices("://").any(|(at, _)| {
        line[at + 3..]
            .split_whitespace()
            .next()
            .is_some_and(|rest| rest.contains('@'))
    }) || line.split_whitespace().any(|word| {
        word.split_once(':').is_some_and(|(user, rest)| {
            !user.is_empty() && rest.char_indices().skip(1).any(|(_, c)| c == '@')
        })
    })
}

/// A character a base64, base64url, JWT or hex secret is made of.
fn is_opaque_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '=' | '_' | '.' | '-')
}

/// Whether `line` holds a run of [`is_opaque_char`] characters over
/// [`OPAQUE_RUN`] long that is not a known id: a hex digest (a container or
/// endpoint id) or a [`CONTAINER_PREFIX`] name made of short or hex pieces.
fn has_opaque_run(line: &str) -> bool {
    line.split(|c: char| !is_opaque_char(c))
        .any(|run| run.chars().count() > OPAQUE_RUN && !is_known_id(run))
}

fn is_hex(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_hexdigit())
}

fn is_known_id(run: &str) -> bool {
    if is_hex(run) {
        return run.len() <= MAX_ID_HEX;
    }
    run.strip_prefix(CONTAINER_PREFIX).is_some_and(|name| {
        name.split('-').all(|piece| {
            piece.chars().all(|c| c.is_ascii_alphanumeric())
                && (is_hex(piece) && piece.len() <= MAX_ID_HEX
                    || piece.chars().count() <= OPAQUE_RUN)
        })
    })
}

/// `v` as a quoted string shows it (Go `%q`, JSON): `\`, `"`, and the
/// control characters escaped.
fn escape_quoted(v: &str) -> String {
    let mut out = String::new();
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out
}

/// `v` percent-encoded, every byte but an unreserved one.
fn escape_url(v: &str) -> String {
    let mut out = String::new();
    for b in v.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// A URL whose query holds a `=` (`?sig=`, `?X-Amz-Signature=`): signed URLs
/// carry their secret there.
fn has_url_query(line: &str) -> bool {
    line.match_indices("://").any(|(at, _)| {
        line[at + 3..]
            .split_whitespace()
            .next()
            .and_then(|word| word.split_once('?'))
            .is_some_and(|(_, query)| query.contains('='))
    })
}

/// What a command was given that its output must not repeat: the values of
/// its own environment, the value of every `K=V` (`-e K=V`, `-eK=V`,
/// `--env=K=V`, `--opt=V`), and what follows a flag that has no `=` of its
/// own (`--health-cmd 'x'`). A value of several lines also counts line by
/// line.
pub(crate) fn given_values<'a>(
    args: impl IntoIterator<Item = &'a str>,
    env_values: impl IntoIterator<Item = String>,
) -> Vec<String> {
    let mut raw: Vec<String> = env_values.into_iter().collect();
    let mut after_flag = false;
    for arg in args {
        let is_flag = arg.starts_with('-');
        if after_flag && !is_flag {
            raw.push(arg.to_string());
        }
        // `--env=K=V` holds `K=V` and `V`
        let mut rest = arg;
        while let Some((_, value)) = rest.split_once('=') {
            raw.push(value.to_string());
            rest = value;
        }
        after_flag = is_flag && !arg.contains('=');
    }
    let mut values = Vec::new();
    for v in raw {
        if v.contains('\n') {
            values.extend(
                v.lines()
                    .filter(|l| l.chars().count() >= MIN_SECRET_LEN)
                    .map(str::to_string),
            );
        }
        // a daemon may give a value back escaped
        for escaped in [escape_quoted(&v), escape_url(&v)] {
            if escaped != v {
                values.push(escaped);
            }
        }
        values.push(v);
    }
    values
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(err: &str, values: &[&str]) -> Option<String> {
        let values: Vec<String> = values.iter().map(|v| v.to_string()).collect();
        safe_excerpt(err.as_bytes(), &values)
    }

    /// `n` characters of short words, nothing like a secret.
    fn filler(n: usize) -> String {
        let mut s: String = "ab ".repeat(n).chars().take(n).collect();
        if s.ends_with(' ') {
            // a line is trimmed, keep the length
            s.pop();
            s.push('x');
        }
        s
    }

    #[test]
    fn the_first_lines_are_kept() {
        let err = "Error response from daemon: port is already allocated\nsecond\nthird\nfourth\n";
        assert_eq!(
            said(err, &[]).unwrap(),
            "Error response from daemon: port is already allocated | second | third"
        );
    }

    #[test]
    fn blank_lines_are_skipped_and_nothing_is_none() {
        assert_eq!(said("\n  \na\n\nb", &[]).unwrap(), "a | b");
        assert_eq!(said("", &[]), None);
        assert_eq!(said(" \n\t\n", &[]), None);
    }

    #[test]
    fn a_line_with_a_sensitive_word_is_withheld_in_any_case() {
        for word in SENSITIVE {
            let err = format!("keep\nbefore {} after\n", word.to_uppercase());
            assert_eq!(
                said(&err, &[]).unwrap(),
                "keep (some output withheld)",
                "{word}"
            );
        }
        assert_eq!(said("Authorization: Bearer abc\n--password x", &[]), None);
    }

    #[test]
    fn nothing_after_a_withheld_line_is_shown() {
        // a secret can go on in the next line
        let err = "a\ntoken:\nnext-line-is-the-secret\nc\n";
        assert_eq!(said(err, &[]).unwrap(), "a (some output withheld)");
        let pem = "failed\n-----BEGIN RSA KEY-----\nMIIEpAIBAAKCAQEA\n-----END RSA KEY-----\nafter";
        assert_eq!(said(pem, &[]).unwrap(), "failed (some output withheld)");
        let pem = "failed\nPRIVATE KEY\nbody\n";
        assert_eq!(said(pem, &[]).unwrap(), "failed (some output withheld)");
        assert_eq!(said("BEGIN\nbody", &[]), None);
    }

    #[test]
    fn a_url_with_a_query_is_withheld_with_what_follows() {
        for line in [
            "get https://host.example/x?sig=abc failed",
            "https://host/p?X-Amz-Signature=deadbeef",
            "see http://h/p?a=1&verify=2",
        ] {
            let err = format!("ok\n{line}\nafter");
            assert_eq!(
                said(&err, &[]).unwrap(),
                "ok (some output withheld)",
                "{line}"
            );
        }
        for line in [
            "get https://host.example/x?plain failed",
            "a ? b = c",
            "no scheme ?x=1",
            "https://host/p ?x=1",
        ] {
            assert_eq!(said(line, &[]).as_deref(), Some(line), "{line}");
        }
    }

    #[test]
    fn a_line_over_the_limit_is_cut_in_the_middle() {
        let exact = filler(MAX_LINE_CHARS);
        assert_eq!(said(&exact, &[]).as_deref(), Some(exact.as_str()));
        let long = format!(
            "{}{}",
            filler(HEAD_CHARS),
            filler(MAX_LINE_CHARS - HEAD_CHARS + 1)
        );
        assert_eq!(long.chars().count(), MAX_LINE_CHARS + 1);
        let head: String = long.chars().take(HEAD_CHARS).collect();
        let tail: String = long.chars().skip(HEAD_CHARS + 2).collect();
        let expected = format!("{head}{ELLIPSIS}{tail}{SUFFIX}");
        assert_eq!(said(&long, &[]).unwrap(), expected);
        // counted in characters, not bytes
        let wide = "\u{e9}".repeat(MAX_LINE_CHARS);
        assert_eq!(said(&wide, &[]).as_deref(), Some(wide.as_str()));
        let wider = "\u{e9}".repeat(MAX_LINE_CHARS + 1);
        let out = said(&wider, &[]).unwrap();
        assert_eq!(
            out.strip_suffix(SUFFIX).unwrap().chars().count(),
            MAX_LINE_CHARS
        );
    }

    #[test]
    fn a_long_line_uses_up_a_place_and_keeps_its_cause() {
        let long = format!("{} port is already allocated", filler(300));
        let err = format!("a\n{long}\nb\nc\nd\n");
        let out = said(&err, &[]).unwrap();
        assert!(out.starts_with("a | ab ab"), "{out}");
        assert!(out.contains("port is already allocated | b"), "{out}");
        assert!(!out.contains(" | c"), "{out}");
        assert!(out.ends_with(SUFFIX), "{out}");
    }

    #[test]
    fn a_docker_daemon_error_keeps_its_cause() {
        let id = "ab12".repeat(16);
        let err = format!(
            "docker: Error response from daemon: driver failed programming external connectivity on endpoint local-ci-{id} ({id}): Bind for 127.0.0.1:3307 failed: port is already allocated\nRun 'docker run --help' for more information\n"
        );
        let out = said(&err, &[]).unwrap();
        assert!(
            out.contains("failed: port is already allocated | Run"),
            "{out}"
        );
        assert!(out.starts_with("docker: Error response"), "{out}");
        assert!(out.ends_with(SUFFIX), "{out}");
    }

    #[test]
    fn a_long_line_with_a_secret_is_still_withheld() {
        let pad = filler(300);
        for secret in ["token", "https://h/x?sig=abc", "https://u:p@h/"] {
            let err = format!("ok\n{pad} {secret} {pad}");
            assert_eq!(said(&err, &[]).unwrap(), format!("ok{SUFFIX}"), "{secret}");
        }
    }

    #[test]
    fn a_given_value_in_a_long_line_is_hidden_before_the_cut() {
        let secret = "HUNTERVALUE123";
        // straddling the end of the kept head
        let line = format!("{}{secret}{}", filler(HEAD_CHARS - 5), filler(300));
        let out = said(&line, &[secret]).unwrap();
        assert!(!out.contains("HUNTER") && !out.contains("VALUE"), "{out}");
        assert!(out.contains(HIDDEN), "{out}");
        // in the kept tail
        let line = format!("{}{secret}", filler(300));
        let out = said(&line, &[secret]).unwrap();
        assert!(out.ends_with(&format!("{HIDDEN}{SUFFIX}")), "{out}");
    }

    #[test]
    fn a_value_the_command_was_given_is_hidden_where_it_stands() {
        let err = "bad value hunter22 here\nab is fine\n\
                   Bind for 127.0.0.1:5432 failed: port is already allocated\n";
        assert_eq!(
            said(err, &["hunter22", "ab", "5432"]).unwrap(),
            "bad value *** here | ab is fine | Bind for 127.0.0.1:*** failed: port is already allocated"
        );
        // exactly the minimum length is hidden, one less is not
        assert_eq!(said("has abcd", &["abcd"]).unwrap(), "has ***");
        assert_eq!(said("has abc", &["abc"]).unwrap(), "has abc");
        // every occurrence, multi-byte text around it
        assert_eq!(said("é abcd é abcd", &["abcd"]).unwrap(), "é *** é ***");
    }

    #[test]
    fn overlapping_and_containing_values_leave_no_part_behind() {
        // overlap: neither alone covers `abcdefgh`
        assert_eq!(
            said("x abcdefgh y", &["abcdef", "cdefgh"]).unwrap(),
            "x *** y"
        );
        // containment, either order
        assert_eq!(
            said("x abcdefgh y", &["abcdefgh", "cdef"]).unwrap(),
            "x *** y"
        );
        assert_eq!(
            said("x abcdefgh y", &["cdef", "abcdefgh"]).unwrap(),
            "x *** y"
        );
        // a value that overlaps itself
        assert_eq!(said("x aaaaaaa y", &["aaaa"]).unwrap(), "x *** y");
        // touching stretches merge, separate ones stay separate
        assert_eq!(said("abcdwxyz", &["abcd", "wxyz"]).unwrap(), "***");
        assert_eq!(said("abcd wxyz", &["abcd", "wxyz"]).unwrap(), "*** ***");
        // a chain of three
        assert_eq!(
            said("abcdefghijkl", &["abcdef", "defghi", "ghijkl"]).unwrap(),
            "***"
        );
    }

    #[test]
    fn a_line_with_a_url_with_credentials_is_withheld() {
        for line in [
            "pull https://user:pw@registry.example/v2/ failed",
            "x http://me@host",
            "a://b/c ok://u@h",
            "mysql://u:pa/ss@host/db",
            "path a://b/c@d",
            "dial user:pass@tcp(db:3306)/app failed",
            "u:p@h",
        ] {
            assert_eq!(said(line, &[]), None, "{line}");
        }
        for line in [
            "get https://registry.example/v2/ failed",
            "mail me@host.example",
            "no scheme",
            "bind 127.0.0.1:3307 failed",
            "a: @b",
        ] {
            assert_eq!(said(line, &[]).as_deref(), Some(line), "{line}");
        }
    }

    #[test]
    fn a_long_line_with_an_opaque_run_is_withheld() {
        // built at run time: a literal of this shape trips secret scanners
        let jwt = format!(
            "{}.{}.{}",
            "eyJ".to_string() + &"Ab1".repeat(10),
            "eyJ".to_string() + &"Cd2".repeat(10),
            "Ef3_".repeat(10)
        );
        let b64 = "Zm9v".repeat(20) + "==";
        let aws = "Qw1/".repeat(10);
        let pass = format!("DB_PASS={}", "x".repeat(250));
        for secret in [jwt.as_str(), b64.as_str(), aws.as_str(), pass.as_str()] {
            let err = format!("ok\n{} {secret} {}", filler(150), filler(100));
            assert_eq!(said(&err, &[]).unwrap(), format!("ok{SUFFIX}"), "{secret}");
            let only = format!("{secret}{}", "=".repeat(250));
            assert_eq!(said(&only, &[]), None, "{secret}");
        }
        // the same words, short, are not hidden by the run rule
        assert_eq!(
            said("ok abcdefghijklmnopqrstuvwxyz", &[]).as_deref(),
            Some("ok abcdefghijklmnopqrstuvwxyz")
        );
    }

    #[test]
    fn ids_of_docker_are_not_opaque() {
        let id = "0123456789abcdef".repeat(4);
        assert!(!has_opaque_run(&format!(
            "endpoint local-ci-{id} ({id}): x"
        )));
        assert!(!has_opaque_run("local-ci-mynamespace-12-34567 x"));
        assert!(has_opaque_run(&format!("{id}0")));
        assert!(has_opaque_run("local-ci-ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ"));
        assert!(has_opaque_run("local-ci-ab_cdefghijklmnopqrstuvwxyz"));
    }

    #[test]
    fn more_secret_words_are_withheld() {
        for line in [
            "DB_PASS=x",
            "MYSQL_PWD=x",
            "PRIVATE_KEY=x",
            "ACCESS_KEY=x",
            "AWS_ACCESS_KEY_ID=x",
            "session=x",
            "Set-Cookie: a=b",
        ] {
            assert_eq!(said(line, &[]), None, "{line}");
        }
    }

    #[test]
    fn a_given_value_is_hidden_when_given_back_escaped() {
        let args = ["-e", "K=a\"b\\c\nd é&x"];
        let values = given_values(args, Vec::new());
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        for echoed in [
            r#"got "a\"b\\c\nd é&x" back"#,
            "got a%22b%5Cc%0Ad%20%C3%A9%26x back",
        ] {
            let out = said(echoed, &values).unwrap();
            assert!(
                !out.contains("a\\\"b") && !out.contains("a%22b") && out.contains(HIDDEN),
                "{echoed} -> {out}"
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
    fn the_values_of_the_arguments_are_found() {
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
            "--health-cmd",
            "curl -u me:pw",
            "-d",
            "--label=k=v1",
            "image:1",
        ];
        let got = given_values(args, vec!["envval".to_string()]);
        for want in [
            "envval",
            "A=one",
            "one",
            "two",
            "three",
            "C=three",
            "four",
            "NOEQUALS",
            "curl -u me:pw",
            "v1",
            "k=v1",
        ] {
            assert!(got.iter().any(|g| g == want), "{want} in {got:?}");
        }
        // the subcommand and the image are not values
        assert!(!got.iter().any(|g| g == "run" || g == "image:1"));
        assert_eq!(given_values(["-e"], Vec::new()), Vec::<String>::new());
    }

    #[test]
    fn a_value_of_several_lines_counts_line_by_line() {
        let got = given_values(["-e", "K=first-line\nab\nthird-line"], Vec::new());
        for want in ["first-line", "third-line", "first-line\nab\nthird-line"] {
            assert!(got.iter().any(|g| g == want), "{want} in {got:?}");
        }
        assert!(!got.iter().any(|g| g == "ab"));
        let got = given_values([], vec!["env-one\nenv-two".to_string()]);
        assert!(got.iter().any(|g| g == "env-two"));
        assert_eq!(
            said(
                "saw third-line and first-line",
                &["first-line\nab\nthird-line"]
            ),
            Some("saw third-line and first-line".to_string()),
            "the whole value is not in the line, the lines are separate values"
        );
        let lines = given_values(["-e", "K=first-line\nthird-line"], Vec::new());
        assert_eq!(
            said(
                "saw third-line and first-line",
                &lines.iter().map(String::as_str).collect::<Vec<_>>()
            )
            .unwrap(),
            "saw *** and ***"
        );
    }
}
