//! Secret values of file formats other than dotenv, for the log mask
//! (spec 22.3, "ログ"). Pure.
//!
//! [`candidates`] sniffs the content, not the file name, and returns
//! `(name, value)` pairs that `envfile::secret_values` filters (minimum
//! length, common values, no repeats) together with the dotenv values. Three
//! sources are read; any of them may be present in one file.
//!
//! * `.npmrc` lines `_auth`, `_authToken` and `_password`, bare or scoped to a
//!   registry (`//registry.example.org/:_authToken=...`). Spaces around `=`
//!   and one pair of quotes are allowed; a value that refers to the
//!   environment (`${NPM_TOKEN}`) is not a secret and is left out.
//! * PEM private key blocks (`-----BEGIN [RSA |EC |OPENSSH |ENCRYPTED ]PRIVATE
//!   KEY-----`). Every base64 body line is a candidate, so a key printed line
//!   by line is masked. A block without its footer counts for the body lines
//!   seen. Public keys and certificates are ignored. Body lines shorter than
//!   the minimum (the last line of a key is often that short) are dropped
//!   here without a skipped-key report: they say nothing about the key.
//! * JSON: the string values of keys that look like secrets (see
//!   [`is_secret_key`]), at any depth, also inside arrays. A string with line
//!   breaks is also offered with the breaks written as `\n`, as the file
//!   spells it, and a PEM private key inside any string contributes its body
//!   lines. Input that is not JSON, or nested deeper than the parser allows,
//!   yields nothing from this source; the line formats still apply.

use std::collections::BTreeSet;

/// Names of the secret kinds, without `-`/`_` and case: a JSON key whose
/// squeezed name is one of these has a secret value.
const SECRET_KEYS: &[&str] = &[
    "token",
    "secret",
    "password",
    "passwd",
    "apikey",
    "privatekey",
    "clientsecret",
    "accesstoken",
    "refreshtoken",
    "auth",
];

/// A key ending (after a `_`) with one of these has a secret value.
const SECRET_SUFFIXES: &[&str] = &["_token", "_secret", "_password", "_key"];

/// Keys that match a suffix above but hold something that is not secret.
const NOT_SECRET_SUFFIXES: &[&str] = &[
    "public_key",
    "primary_key",
    "foreign_key",
    "sort_key",
    "partition_key",
    "cache_key",
    "page_token",
];

/// The `.npmrc` setting names whose value is a credential.
const NPMRC_KEYS: &[&str] = &["_authtoken", "_auth", "_password"];

/// A key as `snake_case`: `-` and a lower-to-upper step become `_`.
fn snake(key: &str) -> String {
    let mut out = String::with_capacity(key.len() + 2);
    let mut prev_lower = false;
    for c in key.chars() {
        if c == '-' {
            out.push('_');
        } else if c.is_ascii_uppercase() && prev_lower {
            out.push('_');
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c.to_ascii_lowercase());
        }
        prev_lower = c.is_ascii_lowercase() || c.is_ascii_digit();
    }
    out
}

/// Whether a JSON key names a secret: it equals one of [`SECRET_KEYS`], or
/// ends with one of [`SECRET_SUFFIXES`], unless it ends with one of
/// [`NOT_SECRET_SUFFIXES`]. Case, `-` and `_` do not matter, and camelCase
/// reads as snake_case (`accessToken`, `access-token`, `ACCESS_TOKEN`).
pub fn is_secret_key(key: &str) -> bool {
    let s = snake(key);
    let squeezed: String = s.chars().filter(|c| *c != '_').collect();
    if SECRET_KEYS.contains(&squeezed.as_str()) {
        return true;
    }
    SECRET_SUFFIXES.iter().any(|x| s.ends_with(x))
        && !NOT_SECRET_SUFFIXES
            .iter()
            .any(|x| s == *x || s.ends_with(&format!("_{x}")))
}

fn trim(s: &str) -> &str {
    s.trim_matches(|c: char| c.is_ascii_whitespace())
}

/// The credential of an `.npmrc` line, with its setting name.
fn npmrc_line(line: &str) -> Option<(String, String)> {
    let line = trim(line);
    if line.starts_with(['#', ';']) {
        return None;
    }
    let (key, value) = line.split_once('=')?;
    let key = trim(key);
    let name = if key.starts_with("//") {
        key.rsplit_once(':')?.1
    } else {
        key
    };
    if !NPMRC_KEYS.contains(&name.to_ascii_lowercase().as_str()) {
        return None;
    }
    let mut value = trim(value);
    for q in ['"', '\''] {
        if let Some(inner) = value.strip_prefix(q).and_then(|v| v.strip_suffix(q)) {
            value = inner;
        }
    }
    // `${VAR}` is a reference to a secret kept elsewhere, not a secret
    if value.contains("${") {
        return None;
    }
    Some((name.to_string(), value.to_string()))
}

fn is_base64_line(l: &str) -> bool {
    l.bytes()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'+' | b'/' | b'='))
}

/// The base64 body lines of every PEM private key block in `text`.
fn pem_body_lines(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut inside = false;
    for raw in text.lines() {
        let line = trim(raw);
        if line.starts_with("-----BEGIN ") && line.ends_with("PRIVATE KEY-----") {
            inside = true;
        } else if line.starts_with("-----") {
            // a footer, or the header of something that is not a private key
            inside = false;
        } else if inside && line.len() >= super::envfile::MIN_MASK_BYTES && is_base64_line(line) {
            out.push(line.to_string());
        }
    }
    out
}

/// The string values of secret keys in `v`. `secret` says that `v` is the
/// value (or an element of the array value) of a secret key named `name`.
fn walk(v: &serde_json::Value, name: &str, secret: bool, out: &mut Vec<(String, Vec<u8>)>) {
    use serde_json::Value;
    match v {
        Value::String(s) => {
            if secret {
                out.push((name.to_string(), s.as_bytes().to_vec()));
            }
            if s.contains('\n') && secret {
                out.push((name.to_string(), s.replace('\n', "\\n").into_bytes()));
            }
            if s.contains("PRIVATE KEY-----") {
                for l in pem_body_lines(s) {
                    out.push((name.to_string(), l.into_bytes()));
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                walk(item, name, secret, out);
            }
        }
        Value::Object(map) => {
            for (k, item) in map {
                walk(item, k, is_secret_key(k), out);
            }
        }
        _ => {}
    }
}

/// `(name, value)` pairs of the secrets in `content` that are not dotenv
/// lines. Nothing is filtered by length here (except PEM body lines, see the
/// module text), and a value may come up more than once.
pub fn candidates(content: &[u8]) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(content) {
        walk(&v, "", false, &mut out);
    }
    let text = String::from_utf8_lossy(content);
    for line in text.lines() {
        if let Some(pair) = npmrc_line(line) {
            out.push((pair.0, pair.1.into_bytes()));
        }
    }
    let mut seen = BTreeSet::new();
    for l in pem_body_lines(&text) {
        if seen.insert(l.clone()) {
            out.push(("PRIVATE KEY".to_string(), l.into_bytes()));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cands(s: &str) -> Vec<(String, String)> {
        candidates(s.as_bytes())
            .into_iter()
            .map(|(k, v)| (k, String::from_utf8(v).unwrap()))
            .collect()
    }

    fn values(s: &str) -> Vec<String> {
        cands(s).into_iter().map(|(_, v)| v).collect()
    }

    /// JSON objects are walked in key order, so compare without order.
    fn sorted(s: &str) -> Vec<String> {
        let mut v = values(s);
        v.sort();
        v
    }

    #[test]
    fn npmrc_credentials_bare_and_scoped() {
        let v = cands(
            "registry=https://registry.example.org/\n\
             //registry.example.org/:_authToken=tok-abcdef123\n\
             //registry.example.org/:_password = \"cGFzcy1iYXNlNjQ=\"\r\n\
             _auth='YXV0aC12YWx1ZQ=='\n\
             @scope:registry=https://other.example.org/\n\
             //x.example.org/:_AUTHTOKEN=upper-case-key\n",
        );
        assert_eq!(
            v,
            [
                ("_authToken".to_string(), "tok-abcdef123".to_string()),
                ("_password".to_string(), "cGFzcy1iYXNlNjQ=".to_string()),
                ("_auth".to_string(), "YXV0aC12YWx1ZQ==".to_string()),
                ("_AUTHTOKEN".to_string(), "upper-case-key".to_string()),
            ]
        );
    }

    #[test]
    fn npmrc_ignores_references_comments_and_other_settings() {
        assert!(values("//r.example.org/:_authToken=${NPM_TOKEN}\n").is_empty());
        assert!(values("_auth=\"${NPM_AUTH}\"\n").is_empty());
        assert!(values("# _authToken=comment-secret1\n; _auth=comment-secret2\n").is_empty());
        assert!(values("always-auth=true\nemail=a@example.org\n").is_empty());
        // a registry URL line whose last `:` part is not a credential name
        assert!(values("//r.example.org:8080/:always-auth=true\n").is_empty());
        // the scope form needs the `//` prefix and a `:`
        assert!(values("//r.example.org/_authToken=nocolon-secret\n").is_empty());
        assert!(values("foo/_authToken=nocolon-secret\n").is_empty());
        // an empty value is a candidate the caller drops
        assert_eq!(values("_auth=\n"), [""]);
        // quotes that do not pair up stay
        assert_eq!(values("_auth=\"abc\n"), ["\"abc"]);
    }

    #[test]
    fn pem_private_keys_give_their_body_lines() {
        let pem = "-----BEGIN RSA PRIVATE KEY-----\r\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,00\n\nMIIEowIBAAKCAQEAfakefakefake\n  bGluZTItZmFrZS1ib2R5LWxpbmU=  \nshort==\n-----END RSA PRIVATE KEY-----\n";
        assert_eq!(
            cands(pem),
            [
                (
                    "PRIVATE KEY".to_string(),
                    "MIIEowIBAAKCAQEAfakefakefake".to_string()
                ),
                (
                    "PRIVATE KEY".to_string(),
                    "bGluZTItZmFrZS1ib2R5LWxpbmU=".to_string()
                ),
            ]
        );
        for kind in ["", "EC ", "OPENSSH ", "ENCRYPTED "] {
            let k = format!("-----BEGIN {kind}PRIVATE KEY-----\nQUJDREVGR0hJSktM\n-----END {kind}PRIVATE KEY-----\n");
            assert_eq!(values(&k), ["QUJDREVGR0hJSktM"], "{kind}");
        }
    }

    #[test]
    fn pem_without_footer_masks_the_body_seen_and_ends_at_any_marker() {
        assert_eq!(
            values("-----BEGIN PRIVATE KEY-----\nQUJDREVGR0hJSktM\nTk9QUVJTVFVWV1g=\n"),
            ["QUJDREVGR0hJSktM", "Tk9QUVJTVFVWV1g="]
        );
        // two blocks, and repeated lines once
        let two = "-----BEGIN PRIVATE KEY-----\nQUJDREVGR0hJSktM\n-----END PRIVATE KEY-----\ntext line here\n-----BEGIN PRIVATE KEY-----\nQUJDREVGR0hJSktM\nWVhaWFlYWVla\n-----END PRIVATE KEY-----\n";
        assert_eq!(values(two), ["QUJDREVGR0hJSktM", "WVhaWFlYWVla"]);
        // after the footer, lines are not part of the key
        assert!(values(
            "-----BEGIN PRIVATE KEY-----\n-----END PRIVATE KEY-----\nQUJDREVGR0hJSktM\n"
        )
        .is_empty());
        // a non-key block ends the key block
        assert!(values(
            "-----BEGIN PRIVATE KEY-----\n-----BEGIN CERTIFICATE-----\nQUJDREVGR0hJSktM\n"
        )
        .is_empty());
    }

    #[test]
    fn public_keys_and_certificates_are_ignored() {
        for kind in [
            "PUBLIC KEY",
            "CERTIFICATE",
            "RSA PUBLIC KEY",
            "CERTIFICATE REQUEST",
        ] {
            let s = format!("-----BEGIN {kind}-----\nQUJDREVGR0hJSktM\n-----END {kind}-----\n");
            assert!(values(&s).is_empty(), "{kind}");
        }
        // a base64 line outside any block
        assert!(values("QUJDREVGR0hJSktM\n").is_empty());
    }

    #[test]
    fn json_secret_keys_at_any_depth() {
        let j = r#"{"name":"belt-demo","version":"1.2.3","token_type":"bearer","key_id":"kid-12345678",
            "public_key":"pub-key-12345678","token_uri":"https://example.org/token",
            "access_token":"at-12345678","Client-Secret":"cs-12345678","apiKey":"ak-12345678",
            "nested":{"db":{"password":"pw-12345678","host":"db.example.org"}},
            "list":[{"refresh_token":"rt-12345678"},"plain-string-12"],
            "tokens":["t1-12345678","t2-12345678"],"stripe_secret":"ss-12345678",
            "number":{"password":12345678,"secret":null,"auth":{"user":"u-12345678"}}}"#;
        assert_eq!(
            sorted(j),
            [
                "ak-12345678",
                "at-12345678",
                "cs-12345678",
                "pw-12345678",
                "rt-12345678",
                "ss-12345678",
            ]
        );
    }

    #[test]
    fn json_key_rules() {
        for k in [
            "token",
            "SECRET",
            "Password",
            "passwd",
            "api_key",
            "api-key",
            "API_KEY",
            "apiKey",
            "apikey",
            "private_key",
            "privateKey",
            "client_secret",
            "clientSecret",
            "access_token",
            "accessToken",
            "access-token",
            "refresh_token",
            "auth",
            "github_token",
            "db_password",
            "signing_key",
            "slack_secret",
            "Auth",
        ] {
            assert!(is_secret_key(k), "{k}");
        }
        for k in [
            "name",
            "version",
            "token_type",
            "token_uri",
            "key_id",
            "public_key",
            "publicKey",
            "ssh_public_key",
            "primary_key",
            "foreign_key",
            "sort_key",
            "partition_key",
            "cache_key",
            "page_token",
            "next_page_token",
            "monkey",
            "authors",
            "authority",
            "keyboard",
            "",
            "tokens",
            "secrets",
        ] {
            assert!(!is_secret_key(k), "{k}");
        }
        assert_eq!(snake("accessToken2Id-X"), "access_token2_id_x");
    }

    #[test]
    fn json_private_key_pem_contributes_body_lines_and_both_spellings() {
        let j = "{\"private_key\":\"-----BEGIN PRIVATE KEY-----\\nQUJDREVGR0hJSktM\\nTk9QUVJTVFVWV1g=\\n-----END PRIVATE KEY-----\\n\",\"note\":\"-----BEGIN PRIVATE KEY-----\\nWVhaWFlYWVla\\n\",\"other\":\"a\\nb\"}";
        let mut want = vec![
            "-----BEGIN PRIVATE KEY-----\nQUJDREVGR0hJSktM\nTk9QUVJTVFVWV1g=\n-----END PRIVATE KEY-----\n",
            "-----BEGIN PRIVATE KEY-----\\nQUJDREVGR0hJSktM\\nTk9QUVJTVFVWV1g=\\n-----END PRIVATE KEY-----\\n",
            "QUJDREVGR0hJSktM",
            "Tk9QUVJTVFVWV1g=",
            // a PEM inside a string of a key that is not a secret name
            "WVhaWFlYWVla",
        ];
        want.sort();
        assert_eq!(sorted(j), want);
    }

    #[test]
    fn json_with_a_pem_that_is_not_a_private_key_gives_nothing() {
        assert!(
            values("{\"cert\":\"-----BEGIN CERTIFICATE-----\\nQUJDREVGR0hJSktM\\n\"}").is_empty()
        );
    }

    #[test]
    fn non_json_and_broken_json_fall_back_to_the_line_formats() {
        assert!(values("").is_empty());
        assert!(values("just text\n").is_empty());
        assert!(values("{\"token\": \"abcdefghij\"").is_empty());
        assert!(values("\"token\"").is_empty());
        assert_eq!(
            values("{\"token\": \"abcdefghij\"\n_auth=YXV0aC12YWx1ZQ==\n"),
            ["YXV0aC12YWx1ZQ=="]
        );
        assert!(candidates(&[0xff, 0xfe, b'=']).is_empty());
    }

    #[test]
    fn deep_and_huge_json_do_not_overflow_the_stack() {
        let deep = format!("{}1{}", "[".repeat(200_000), "]".repeat(200_000));
        assert!(candidates(deep.as_bytes()).is_empty());
        let deep_obj = format!("{}1{}", "{\"a\":".repeat(100_000), "}".repeat(100_000));
        assert!(candidates(deep_obj.as_bytes()).is_empty());
        // within the parser's limit the walk still finds the value
        let ok = format!(
            "{{\"token\":{}\"abcdefghij\"{}}}",
            "[".repeat(50),
            "]".repeat(50)
        );
        assert_eq!(values(&ok), ["abcdefghij"]);
        let many = format!("[{}]", vec!["{\"token\":\"abcdefghij\"}"; 20_000].join(","));
        assert_eq!(candidates(many.as_bytes()).len(), 20_000);
    }
}
