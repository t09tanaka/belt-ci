//! Redaction for the `doctor --bundle` archive. Pure: text, JSON and TOML in,
//! text, JSON and TOML out; nothing here reads a file or the environment.
//!
//! What it does, in this order, to every string it is given:
//! 1. every known secret (and its base64 and hex forms) becomes `***`;
//! 2. the value of an assignment whose name looks secret (`TOKEN=...`,
//!    `"password": "..."`, `password: ...`, `Authorization: Bearer ...`) and
//!    the credential after an auth scheme word (`Bearer <token>`,
//!    `Basic <base64>`, `token <value>`) becomes `***`;
//! 3. the user part of a URL (`scheme://user:pass@host`) becomes `***`;
//! 4. the home directory (and any `/Users/<name>`, `/home/<name>`) becomes `~`.
//!
//! In JSON and TOML, the value of a key whose name looks secret (and
//! everything under such a key) becomes `***`, and the user part of an `ssh`
//! destination is dropped. TOML comments are not kept.
//!
//! It is a safety net, not a guarantee: a secret that was transformed by the
//! program that printed it, under a name that does not look secret, is not
//! recognised.

use crate::secrets::mask::Masker;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine;
use serde_json::Value;
use std::collections::BTreeMap;

/// What a redacted value is replaced with.
pub const REDACTED: &str = "***";
/// Secrets shorter than this are not scanned for: they would match everywhere.
const MIN_SECRET: usize = 8;
/// A name containing any of these (compared in lower case) is secret.
const SECRET_WORDS: &[&str] = &[
    "token",
    "secret",
    "password",
    "passwd",
    "passphrase",
    "credential",
    "auth",
    "apikey",
    "private",
    "cookie",
];
/// A name with one of these as a whole word (`api_key`, `ssh-pwd`) is secret.
const SECRET_PARTS: &[&str] = &["key", "keys", "pwd", "pat"];

/// Does a variable, option or key called `name` hold a secret?
pub fn secret_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    SECRET_WORDS.iter().any(|w| lower.contains(w))
        || lower.ends_with("key")
        || lower
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|part| SECRET_PARTS.contains(&part))
}

/// `host` from `user@host` (each space-separated word of `destination`).
pub fn without_ssh_user(destination: &str) -> String {
    destination
        .split(' ')
        .map(|word| word.rsplit_once('@').map_or(word, |(_, host)| host))
        .collect::<Vec<_>>()
        .join(" ")
}

fn hex_decode(text: &[u8]) -> Option<Vec<u8>> {
    if text.is_empty() || !text.len().is_multiple_of(2) || !text.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    text.chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
        .collect()
}

fn hex_encode(bytes: &[u8], upper: bool) -> String {
    bytes
        .iter()
        .map(|b| {
            if upper {
                format!("{b:02X}")
            } else {
                format!("{b:02x}")
            }
        })
        .collect()
}

/// The strings to look for when `raw` is a secret: itself (trimmed), the bytes
/// it spells when it is hex, and base64 (four alphabets) and hex of those.
/// Values shorter than [`MIN_SECRET`] bytes are not scanned for.
pub fn secret_patterns(raw: &[u8]) -> Vec<Vec<u8>> {
    let text = raw.trim_ascii();
    let mut bases = vec![text.to_vec()];
    bases.extend(hex_decode(text));
    let mut out = Vec::new();
    for base in bases.into_iter().filter(|b| b.len() >= MIN_SECRET) {
        out.push(base.clone());
        out.push(STANDARD.encode(&base).into_bytes());
        out.push(STANDARD_NO_PAD.encode(&base).into_bytes());
        out.push(URL_SAFE.encode(&base).into_bytes());
        out.push(URL_SAFE_NO_PAD.encode(&base).into_bytes());
        out.push(hex_encode(&base, false).into_bytes());
        out.push(hex_encode(&base, true).into_bytes());
    }
    out
}

/// The patterns of the values of every secret-looking variable of `env`.
pub fn env_secret_patterns(env: &BTreeMap<String, String>) -> Vec<Vec<u8>> {
    env.iter()
        .filter(|(name, _)| secret_name(name))
        .flat_map(|(_, value)| secret_patterns(value.as_bytes()))
        .collect()
}

fn is_name_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_' || c == b'-'
}

/// A character that continues a path component or word: a home path is not
/// recognised in the middle of one.
fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-'
}

/// How many bytes from `at` are spaces.
fn spaces(b: &[u8], at: usize) -> usize {
    b[at..].iter().take_while(|c| **c == b' ').count()
}

/// Auth scheme words: the credential after one of them is part of the value of
/// a header-style `name: value`.
const SCHEMES: &[&str] = &["bearer", "basic", "token", "negotiate", "ntlm"];

/// Where the value of `NAME=value` / `"name": value` / `name: value` (a
/// space after the colon, header or YAML style) starts and ends, when the
/// text after a name that ends at `at` is an assignment of a non-empty value.
fn value_span(s: &str, at: usize) -> Option<(usize, usize)> {
    let b = s.as_bytes();
    let json = b.get(at) == Some(&b'"');
    let mut k = at + usize::from(json);
    k += spaces(b, k);
    match b.get(k) {
        Some(b'=') => {}
        Some(b':') if json || b.get(k + 1) == Some(&b' ') => {}
        _ => return None,
    }
    k += 1;
    k += spaces(b, k);
    let start = k;
    let first = *b.get(start)?;
    if first == b'\n' || first == b'\r' {
        return None;
    }
    if first == b'"' || first == b'\'' {
        let rest = &b[start + 1..];
        return Some(match rest.iter().position(|c| *c == first || *c == b'\n') {
            Some(n) => (start, start + 1 + n + usize::from(rest[n] == first)),
            None => (start, b.len()),
        });
    }
    let stop = |c: &u8| c.is_ascii_whitespace() || (json && (*c == b',' || *c == b'}'));
    let word_end = |from: usize| {
        b[from..]
            .iter()
            .position(stop)
            .map_or(b.len(), |n| from + n)
    };
    let mut end = word_end(start);
    // `Authorization: Bearer abc`: the credential is the next word
    if !json && SCHEMES.contains(&s[start..end].to_ascii_lowercase().as_str()) {
        let next = end + spaces(b, end);
        if b.get(next).is_some_and(|c| !c.is_ascii_whitespace()) {
            end = word_end(next);
        }
    }
    Some((start, end))
}

/// A word that looks like a credential: long enough, made of token
/// characters, and not an ordinary lower-case or capitalised word.
fn credential_like(word: &[u8]) -> bool {
    word.len() >= MIN_SECRET
        && word
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || b"._~+/=-".contains(c))
        && (word.iter().any(|c| !c.is_ascii_alphabetic())
            || word[1..].iter().any(u8::is_ascii_uppercase))
}

/// The credential after `Bearer`, `Basic` or `token` replaced, wherever it
/// stands (a log line that prints a header without its name).
fn auth_schemes(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut done = 0;
    for (i, _) in s.char_indices() {
        if i < done || (i > 0 && b[i - 1].is_ascii_alphanumeric()) {
            continue;
        }
        let word = b[i..]
            .iter()
            .take_while(|c| c.is_ascii_alphanumeric())
            .count();
        let scheme = ["bearer", "basic", "token"]
            .iter()
            .any(|w| s[i..i + word].eq_ignore_ascii_case(w));
        let start = i + word + spaces(b, i + word);
        let credential = b[start..]
            .iter()
            .take_while(|c| c.is_ascii_alphanumeric() || b"._~+/=-".contains(c))
            .count();
        if scheme && start > i + word && credential_like(&b[start..start + credential]) {
            out.push_str(&s[done..start]);
            out.push_str(REDACTED);
            done = start + credential;
        }
    }
    out.push_str(&s[done..]);
    out
}

/// Values of secret-looking assignments replaced.
fn assignments(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    // Bytes before this are already written.
    let mut done = 0;
    for (i, ch) in s.char_indices() {
        let starts_name =
            (ch.is_ascii_alphabetic() || ch == '_') && (i == 0 || !is_name_char(b[i - 1]));
        if i < done || !starts_name {
            if i >= done {
                out.push(ch);
            }
            continue;
        }
        let j = i + b[i..].iter().take_while(|c| is_name_char(**c)).count();
        match secret_name(&s[i..j]).then(|| value_span(s, j)).flatten() {
            Some((start, end)) => {
                out.push_str(&s[i..start]);
                out.push_str(REDACTED);
                done = end;
            }
            None => {
                out.push_str(&s[i..j]);
                done = j;
            }
        }
    }
    out
}

/// `scheme://user:pass@host` with the user part replaced.
fn userinfo(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(at) = rest.find("://") {
        let (head, tail) = rest.split_at(at + 3);
        out.push_str(head);
        let end = tail
            .find(|c: char| c == '/' || c.is_whitespace() || c == '"' || c == '\'')
            .unwrap_or(tail.len());
        let authority = &tail[..end];
        match authority.rfind('@') {
            Some(at) => {
                out.push_str(REDACTED);
                out.push_str(&authority[at..]);
            }
            None => out.push_str(authority),
        }
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}

/// What redacts: the home directories of this user, and the secrets to find.
#[derive(Clone, Debug)]
pub struct Redactor {
    /// Absolute, no trailing slash, longest first.
    homes: Vec<String>,
    masker: Masker,
}

impl Redactor {
    /// `homes`: the user's home directory in every spelling known (a path and
    /// its canonical form). `secrets`: the byte strings to find, see
    /// [`secret_patterns`].
    pub fn new(homes: &[String], secrets: impl IntoIterator<Item = Vec<u8>>) -> Self {
        let mut homes: Vec<String> = homes
            .iter()
            .map(|h| h.trim_end_matches('/').to_owned())
            .filter(|h| h.starts_with('/') && h.len() > 1)
            .collect();
        homes.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        homes.dedup();
        Redactor {
            homes,
            masker: Masker::new(secrets),
        }
    }

    /// `bytes` with every known secret replaced.
    pub fn scrub(&self, bytes: &[u8]) -> Vec<u8> {
        self.masker.mask(bytes)
    }

    /// Length of the home path that starts at `i`, if one does.
    fn home_at(&self, s: &str, i: usize) -> Option<usize> {
        if s[..i].chars().next_back().is_some_and(is_word_char) {
            return None;
        }
        let rest = &s[i..];
        let ends_there = |n: usize| !rest[n..].chars().next().is_some_and(is_word_char);
        if let Some(home) = self.homes.iter().find(|h| rest.starts_with(h.as_str())) {
            if ends_there(home.len()) {
                return Some(home.len());
            }
        }
        let prefix = ["/Users/", "/home/"]
            .into_iter()
            .find(|p| rest.starts_with(p))?;
        let user = rest[prefix.len()..]
            .find(|c: char| !is_word_char(c))
            .unwrap_or(rest.len() - prefix.len());
        (user > 0).then_some(prefix.len() + user)
    }

    fn home_paths(&self, s: &str) -> String {
        let mut out = String::with_capacity(s.len());
        // Bytes before this are inside a home path already written as `~`.
        let mut done = 0;
        for (i, ch) in s.char_indices() {
            if i < done {
                continue;
            }
            match (ch == '/').then(|| self.home_at(s, i)).flatten() {
                Some(n) => {
                    out.push('~');
                    done = i + n;
                }
                None => out.push(ch),
            }
        }
        out
    }

    /// `s` with secrets, secret assignments, URL users and home paths replaced.
    pub fn text(&self, s: &str) -> String {
        let masked = self.masker.mask(s.as_bytes());
        let masked = String::from_utf8_lossy(&masked);
        self.home_paths(&userinfo(&auth_schemes(&assignments(&masked))))
    }

    /// `value` with every string redacted by [`Self::text`], the value of
    /// every secret-looking key replaced, and `ssh` destinations reduced to
    /// their host.
    pub fn json(&self, value: &Value) -> Value {
        match value {
            Value::String(s) => Value::String(self.text(s)),
            Value::Array(items) => Value::Array(items.iter().map(|v| self.json(v)).collect()),
            Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(k, v)| {
                        let v = match v {
                            _ if secret_name(k) => self.hide_json(v),
                            Value::String(s) if k == "ssh" => {
                                Value::String(self.text(&without_ssh_user(s)))
                            }
                            _ => self.json(v),
                        };
                        (self.text(k), v)
                    })
                    .collect(),
            ),
            other => other.clone(),
        }
    }

    /// Every leaf under a secret key, replaced.
    fn hide_json(&self, value: &Value) -> Value {
        match value {
            Value::Array(items) => Value::Array(items.iter().map(|v| self.hide_json(v)).collect()),
            Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(k, v)| (self.text(k), self.hide_json(v)))
                    .collect(),
            ),
            _ => Value::String(REDACTED.into()),
        }
    }

    fn toml_value(&self, value: &toml::Value, hidden: bool) -> toml::Value {
        match value {
            toml::Value::Array(items) => {
                toml::Value::Array(items.iter().map(|v| self.toml_value(v, hidden)).collect())
            }
            toml::Value::Table(table) => toml::Value::Table(self.toml_table_of(table, hidden)),
            _ if hidden => toml::Value::String(REDACTED.into()),
            toml::Value::String(s) => toml::Value::String(self.text(s)),
            other => other.clone(),
        }
    }

    fn toml_table_of(&self, table: &toml::Table, hidden: bool) -> toml::Table {
        table
            .iter()
            .map(|(k, v)| {
                let v = match v {
                    toml::Value::String(s) if k == "ssh" && !hidden => {
                        toml::Value::String(self.text(&without_ssh_user(s)))
                    }
                    _ => self.toml_value(v, hidden || secret_name(k)),
                };
                (self.text(k), v)
            })
            .collect()
    }

    /// The TOML document `src`, redacted. `None` when it does not parse: the
    /// parse error quotes the text, so it is not passed on.
    pub fn toml_table(&self, src: &str) -> Option<toml::Table> {
        let table: toml::Table = src.parse().ok()?;
        Some(self.toml_table_of(&table, false))
    }

    /// [`Self::toml_table`], written out.
    pub fn toml(&self, src: &str) -> Option<String> {
        toml::to_string(&self.toml_table(src)?).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const CANARY: &str = "canary-secret-value-0123456789";

    fn redactor() -> Redactor {
        Redactor::new(
            &["/home/alice/".into(), "/".into(), "relative".into()],
            secret_patterns(CANARY.as_bytes()),
        )
    }

    #[test]
    fn names_that_look_secret() {
        for name in [
            "TOKEN",
            "github_token",
            "MY_SECRET",
            "Password",
            "db_passwd",
            "ssh_passphrase",
            "credentials",
            "SSH_AUTH_SOCK",
            "apikey",
            "api_key",
            "api-keys",
            "private",
            "session_cookie",
            "user_pwd",
            "pat",
            "sshkey",
        ] {
            assert!(secret_name(name), "{name}");
        }
        for name in ["PATH", "HOME", "labels", "priority", "monkeys", "ssh", "id"] {
            assert!(!secret_name(name), "{name}");
        }
    }

    #[test]
    fn ssh_destinations_keep_the_host() {
        assert_eq!(without_ssh_user("bob@build-1"), "build-1");
        assert_eq!(without_ssh_user("build-1"), "build-1");
        assert_eq!(without_ssh_user("-p 22 bob@x@host"), "-p 22 host");
    }

    #[test]
    fn hex_is_decoded_only_when_it_is_whole_hex() {
        assert_eq!(hex_decode(b"00ffA1"), Some(vec![0, 255, 161]));
        assert_eq!(hex_decode(b""), None);
        assert_eq!(hex_decode(b"abc"), None);
        assert_eq!(hex_decode(b"zz"), None);
    }

    #[test]
    fn a_secret_is_looked_for_in_every_encoding() {
        let raw = b"  0123456789abcdef0123456789abcdef\n";
        let patterns = secret_patterns(raw);
        let text = b"0123456789abcdef0123456789abcdef";
        let decoded = hex_decode(text).unwrap();
        for expected in [
            text.to_vec(),
            STANDARD.encode(text).into_bytes(),
            URL_SAFE_NO_PAD.encode(text).into_bytes(),
            decoded.clone(),
            STANDARD.encode(&decoded).into_bytes(),
            STANDARD_NO_PAD.encode(&decoded).into_bytes(),
            URL_SAFE.encode(&decoded).into_bytes(),
            hex_encode(&decoded, true).into_bytes(),
            b"0123456789ABCDEF0123456789ABCDEF".to_vec(),
        ] {
            assert!(patterns.contains(&expected));
        }
        // too short to scan for
        assert!(secret_patterns(b"short").is_empty());
        assert!(secret_patterns(b"").is_empty());
        // 8 hex digits are 4 bytes: only the text itself is long enough
        assert_eq!(secret_patterns(b"deadbeef").len(), 7);
    }

    #[test]
    fn the_values_of_secret_variables_are_patterns() {
        let env: BTreeMap<String, String> = [
            ("SECRET_TOKEN", CANARY),
            ("PATH", "/usr/bin:/bin:/usr/local/bin"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
        let patterns = env_secret_patterns(&env);
        assert!(patterns.contains(&CANARY.as_bytes().to_vec()));
        assert!(!patterns.iter().any(|p| p.starts_with(b"/usr")));
    }

    #[test]
    fn home_directories_become_a_tilde() {
        let r = redactor();
        assert_eq!(r.text("/home/alice/src/x"), "~/src/x");
        assert_eq!(r.text("at /home/alice"), "at ~");
        assert_eq!(r.text("/home/alice2/src"), "~/src");
        assert_eq!(
            r.text("/usr/bin:/Users/bob/.cargo/bin:/home/carol/bin"),
            "/usr/bin:~/.cargo/bin:~/bin"
        );
        assert_eq!(r.text("file:///Users/bob/x"), "file://~/x");
        assert_eq!(r.text("/Users/ and /home/"), "/Users/ and /home/");
        assert_eq!(r.text("/Users/"), "/Users/");
        // inside a longer word or path: not a home
        assert_eq!(r.text("https://h/app/home/x"), "https://h/app/home/x");
        assert_eq!(r.text("a.b/Users/bob"), "a.b/Users/bob");
        assert_eq!(r.text("./Users/bob"), "./Users/bob");
        assert_eq!(r.text("a_/Users/bob"), "a_/Users/bob");
        assert_eq!(r.text("a-/Users/bob"), "a-/Users/bob");
        assert_eq!(r.text("/opt/tool"), "/opt/tool");
        // not valid homes: ignored, nothing replaced
        assert_eq!(r.homes, vec!["/home/alice".to_owned()]);
        // non-ASCII text survives
        assert_eq!(r.text("héllo /home/alice/日本"), "héllo ~/日本");
    }

    #[test]
    fn the_longest_home_wins_and_repeats_collapse() {
        let r = Redactor::new(
            &["/h/a".into(), "/h/a/b".into(), "/h/a".into()],
            Vec::<Vec<u8>>::new(),
        );
        assert_eq!(r.homes, vec!["/h/a/b".to_owned(), "/h/a".to_owned()]);
        assert_eq!(r.text("/h/a/b/c /h/a/c"), "~/c ~/c");
    }

    #[test]
    fn known_secrets_are_masked_in_text_and_bytes() {
        let r = redactor();
        assert_eq!(r.text(&format!("x {CANARY} y")), "x *** y");
        let b64 = STANDARD.encode(CANARY);
        assert_eq!(r.text(&format!("[{b64}]")), "[***]");
        assert_eq!(r.scrub(format!("a{CANARY}b").as_bytes()), b"a***b");
    }

    #[test]
    fn secret_assignments_lose_their_value() {
        let r = redactor();
        assert_eq!(r.text("SECRET_TOKEN=abc def"), "SECRET_TOKEN=*** def");
        assert_eq!(r.text("env: API_KEY='a b c' x"), "env: API_KEY=*** x");
        assert_eq!(r.text("password = \"p w\" z"), "password = *** z");
        assert_eq!(r.text("TOKEN=\"unclosed\nnext"), "TOKEN=***\nnext");
        assert_eq!(r.text("TOKEN='unclosed"), "TOKEN=***");
        assert_eq!(
            r.text(r#"{"token": "abc", "n": 1, "secret":12,"x":2}"#),
            r#"{"token": ***, "n": 1, "secret":***,"x":2}"#
        );
        // header and YAML style: a space after the colon
        assert_eq!(r.text("password: hunter2"), "password: ***");
        assert_eq!(r.text("  api_key: 'a b' z"), "  api_key: *** z");
        assert_eq!(r.text("token: abc def"), "token: *** def");
        assert_eq!(
            r.text("Authorization: Bearer abc.def-1 next"),
            "Authorization: *** next"
        );
        assert_eq!(r.text("auth: Basic dXNlcjpwYXNz"), "auth: ***");
        assert_eq!(r.text("auth: Token  tk\nnext"), "auth: ***\nnext");
        assert_eq!(r.text("auth: Bearer"), "auth: ***");
        assert_eq!(r.text("auth: Bearer \nnext"), "auth: *** \nnext");
        assert_eq!(r.text("auth: bearer x y"), "auth: *** y");
        // prose, a colon without a space, an empty value and other names stay
        assert_eq!(r.text("token:abc"), "token:abc");
        assert_eq!(r.text("token: "), "token: ");
        assert_eq!(r.text("token:\nnext"), "token:\nnext");
        assert_eq!(r.text("mode: fast"), "mode: fast");
        assert_eq!(r.text("a token: x"), "a token: ***");
        assert_eq!(r.text("TOKEN="), "TOKEN=");
        assert_eq!(r.text("TOKEN=\n"), "TOKEN=\n");
        assert_eq!(r.text("TOKEN=\r\n"), "TOKEN=\r\n");
        assert_eq!(r.text("TOKEN"), "TOKEN");
        assert_eq!(r.text("PATH=/usr/bin"), "PATH=/usr/bin");
        assert_eq!(r.text("xTOKEN=abc"), "xTOKEN=***");
        assert_eq!(r.text("_auth=abc é"), "_auth=*** é");
        assert_eq!(r.text("é TOKEN=a"), "é TOKEN=***");
        assert_eq!(r.text("1TOKEN=abc"), "1TOKEN=abc");
    }

    #[test]
    fn auth_scheme_credentials_are_replaced_wherever_they_stand() {
        let r = redactor();
        assert_eq!(r.text("sent Bearer abc123xyz ok"), "sent Bearer *** ok");
        assert_eq!(r.text("BEARER  eyJh.bGci.sig_-~+/="), "BEARER  ***");
        assert_eq!(r.text("Basic dXNlcjpwYXNz,"), "Basic ***,");
        assert_eq!(r.text("got token ghp_abcdef12 done"), "got token *** done");
        assert_eq!(
            r.text("Bearer a1b2c3d4 Basic dXNlcjpwYXNz"),
            "Bearer *** Basic ***"
        );
        // a short word, an ordinary word and a missing space are not credentials
        assert_eq!(r.text("Bearer abc1234"), "Bearer abc1234");
        assert_eq!(r.text("basic configuration"), "basic configuration");
        assert_eq!(r.text("token Expiration"), "token Expiration");
        assert_eq!(r.text("token Aaaaaaaa"), "token Aaaaaaaa");
        assert_eq!(r.text("Bearerabc12345"), "Bearerabc12345");
        assert_eq!(r.text("Bearer"), "Bearer");
        assert_eq!(r.text("Bearer.abcdefg1"), "Bearer.abcdefg1");
        assert_eq!(r.text("xBearer abc12345 Bearer"), "xBearer abc12345 Bearer");
        assert_eq!(r.text("Bearer abc 12345678"), "Bearer abc 12345678");
        assert_eq!(r.text("Bearer aB cdefghij"), "Bearer aB cdefghij");
        assert_eq!(r.text("token Abcdefgh9"), "token ***");
        assert_eq!(r.text("token abcdefgH"), "token ***");
        assert_eq!(r.text("token abc*defgh1"), "token abc*defgh1");
        assert_eq!(r.text("é Bearer abc12345"), "é Bearer ***");
    }

    #[test]
    fn urls_lose_their_user() {
        let r = redactor();
        assert_eq!(
            r.text("git clone https://bob:pw@host/x.git and ssh://git@h"),
            "git clone https://***@host/x.git and ssh://***@h"
        );
        assert_eq!(r.text("see https://host/a@b"), "see https://host/a@b");
        assert_eq!(r.text("\"http://u@h\""), "\"http://***@h\"");
        assert_eq!(r.text("http://host a@b"), "http://host a@b");
        assert_eq!(r.text("\"http://host\" a@b"), "\"http://host\" a@b");
        assert_eq!(r.text("'http://host' a@b"), "'http://host' a@b");
        assert_eq!(r.text("tail ://"), "tail ://");
    }

    #[test]
    fn json_values_keys_and_ssh_are_redacted() {
        let r = redactor();
        let out = r.json(&json!({
            "ssh": "bob@/home/alice/host",
            "api_key": "abc",
            "token": {"a": ["b", {"c": 1}], "d": null},
            "/home/alice/key": "x",
            "list": ["/home/alice/a", 5, true, null],
            "n": 3,
            "mail": "bob@example.org",
            "nested": {"ssh": 7, "note": CANARY},
        }));
        assert_eq!(
            out,
            json!({
                "ssh": "~/host",
                "api_key": "***",
                "token": {"a": ["***", {"c": "***"}], "d": "***"},
                "~/key": "***",
                "list": ["~/a", 5, true, null],
                "n": 3,
                "mail": "bob@example.org",
                "nested": {"ssh": 7, "note": "***"},
            })
        );
    }

    #[test]
    fn toml_is_redacted_and_comments_are_dropped() {
        let r = redactor();
        let out = r
            .toml(
                r#"
# home /home/alice and a note
schema_version = 1
token = "abc"
mail = "bob@example.org"
[secrets]
a = 1
b = ["x", { c = true }]
[[workers]]
id = "w1"
ssh = "bob@build-1"
binary = "/home/alice/bin/belt"
priority = 3
labels = ["gpu"]
ephemeral = false
password = ["p"]
[nested.ssh]
inner = "u@h"
"#,
            )
            .unwrap();
        let back: toml::Table = out.parse().unwrap();
        assert_eq!(back["token"].as_str(), Some("***"));
        assert_eq!(back["mail"].as_str(), Some("bob@example.org"));
        assert_eq!(back["schema_version"].as_integer(), Some(1));
        assert_eq!(back["secrets"]["a"].as_str(), Some("***"));
        assert_eq!(back["secrets"]["b"][0].as_str(), Some("***"));
        assert_eq!(back["secrets"]["b"][1]["c"].as_str(), Some("***"));
        let worker = &back["workers"][0];
        assert_eq!(worker["ssh"].as_str(), Some("build-1"));
        assert_eq!(worker["binary"].as_str(), Some("~/bin/belt"));
        assert_eq!(worker["priority"].as_integer(), Some(3));
        assert_eq!(worker["labels"][0].as_str(), Some("gpu"));
        assert_eq!(worker["ephemeral"].as_bool(), Some(false));
        assert_eq!(worker["password"][0].as_str(), Some("***"));
        assert_eq!(back["nested"]["ssh"]["inner"].as_str(), Some("u@h"));
        assert!(!out.contains("alice") && !out.contains("# "));
    }

    #[test]
    fn a_secret_ssh_destination_is_hidden_whole() {
        let r = redactor();
        let out = r.toml("[token]\nssh = \"u@h\"\n").unwrap();
        assert!(out.contains("***") && !out.contains("h\""), "{out}");
    }

    #[test]
    fn toml_that_does_not_parse_is_refused() {
        let r = redactor();
        assert!(r.toml("token = = 1 /home/alice").is_none());
        assert!(r.toml_table("[").is_none());
    }
}
