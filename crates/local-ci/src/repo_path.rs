//! Paths a workflow names inside the repository (`uses: ./.github/actions/x`,
//! `uses: ./.github/workflows/w.yml`, `actions/checkout`'s `path`): what they
//! may be. Pure; the one rule for all of them.

/// `path` as a plain relative path inside the repository: `./` and `.` parts
/// and repeated or trailing slashes dropped, `a/../b` folded. `None` for an
/// absolute path, a `~` path, one that climbs out of the repository, one with
/// a backslash or a NUL, and an empty one. `""` is never returned.
pub fn normalize(path: &str) -> Option<String> {
    if path.starts_with('/') || path.starts_with('~') || path.contains(['\\', '\0']) {
        return None;
    }
    let mut parts: Vec<&str> = Vec::new();
    for c in path.split('/') {
        match c {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            c => parts.push(c),
        }
    }
    if parts.is_empty() {
        return None;
    }
    Some(parts.join("/"))
}

/// The directory of a repository path: `a/b/c.yml` → `a/b`, `c.yml` → `""`.
pub fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(d, _)| d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_paths() {
        assert_eq!(
            normalize("./.github/actions/x").as_deref(),
            Some(".github/actions/x")
        );
        assert_eq!(normalize("a//b/./c/").as_deref(), Some("a/b/c"));
        assert_eq!(normalize("a/../b").as_deref(), Some("b"));
        assert_eq!(normalize("a/b/../../c").as_deref(), Some("c"));
    }

    #[test]
    fn paths_that_leave_or_say_nothing() {
        for p in [
            "",
            ".",
            "./",
            "a/..",
            "..",
            "../x",
            "a/../../x",
            "/etc/passwd",
            "~/x",
            "a\\..\\b",
            "a\0b",
        ] {
            assert_eq!(normalize(p), None, "{p:?}");
        }
    }

    #[test]
    fn parents() {
        assert_eq!(parent("a/b/c.yml"), "a/b");
        assert_eq!(parent("c.yml"), "");
    }
}
