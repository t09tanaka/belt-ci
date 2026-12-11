//! `[policy] allowed_repos`: which repositories a run may come from. Pure:
//! the patterns are parsed once (a bad one refuses the config) and each
//! submission's repository identity is matched against them.
//!
//! An identity is what the capture records (spec chapter 9): `github:` and
//! the last two path segments of the `origin` remote, or `root:` and the
//! repository's first commit when it has no usable `origin`, or none outside
//! Git. The `github:` form does not prove the host: it is named after the
//! remote's path, whatever the host is. The policy is a guard against running
//! work of repositories nobody meant to run, not a sandbox.
//!
//! - No pattern (the table or key left out, or an empty list): every run is
//!   allowed, as before the policy existed.
//! - Otherwise only a matching identity is allowed. A run with no identity,
//!   or with one that is not of a form the patterns can name, is refused:
//!   a restriction never fails open.
//! - Owners and names compare without regard to ASCII case, as GitHub does.
//!   One `.git` ending of the identity's name is ignored. `*` stands for any
//!   name of one owner, and only there; it never crosses `/` or `:`.

use std::fmt;

/// The parsed list. `Default` is the unrestricted policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AllowedRepos {
    /// As written, for showing the policy.
    written: Vec<String>,
    patterns: Vec<Pattern>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Pattern {
    /// `github:<owner>/<name>`, or `github:<owner>/*` (`name: None`).
    Github { owner: String, name: Option<String> },
    /// `root:<commit>`: a repository without a GitHub-style origin.
    Root(String),
}

/// Why a run was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Denied {
    pub repository_id: Option<String>,
    pub allowed: Vec<String>,
}

impl fmt::Display for Denied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let allowed = self.allowed.join(", ");
        match &self.repository_id {
            Some(id) => write!(
                f,
                "repository {id:?} is not in [policy] allowed_repos ({allowed}); nothing was submitted"
            ),
            None => write!(
                f,
                "this source has no repository identity (not in Git, or no origin and no commit), and [policy] allowed_repos admits only {allowed}; nothing was submitted"
            ),
        }
    }
}

impl std::error::Error for Denied {}

/// A GitHub owner or repository name: ASCII letters, digits, `-`, `_` and
/// `.`, not `.` or `..`. Lowercased.
fn segment(s: &str) -> Option<String> {
    let ok = !s.is_empty()
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b));
    ok.then(|| s.to_ascii_lowercase())
}

/// A repository name, of a pattern or an identity alike: a [`segment`]
/// without one `.git` ending (a remote URL may carry it or not). Patterns and
/// identities are read by this same rule, so a name that is `.git` alone
/// (empty here) still names only itself.
fn repository(s: &str) -> Option<String> {
    let name = segment(s)?;
    Some(
        name.strip_suffix(".git")
            .map_or(name.clone(), str::to_owned),
    )
}

/// A full commit id: 40 (SHA-1) or 64 (SHA-256) hex digits. Lowercased.
fn commit(s: &str) -> Option<String> {
    let ok = matches!(s.len(), 40 | 64) && s.bytes().all(|b| b.is_ascii_hexdigit());
    ok.then(|| s.to_ascii_lowercase())
}

fn pattern(text: &str) -> Option<Pattern> {
    if let Some(rest) = text.strip_prefix("github:") {
        let (owner, name) = rest.split_once('/')?;
        let owner = segment(owner)?;
        let name = if name == "*" {
            None
        } else {
            Some(repository(name)?)
        };
        return Some(Pattern::Github { owner, name });
    }
    commit(text.strip_prefix("root:")?).map(Pattern::Root)
}

/// An identity as the capture records it, in the form patterns name.
fn identity(id: &str) -> Option<Pattern> {
    if let Some(rest) = id.strip_prefix("github:") {
        let (owner, name) = rest.split_once('/')?;
        return Some(Pattern::Github {
            owner: segment(owner)?,
            name: Some(repository(name)?),
        });
    }
    commit(id.strip_prefix("root:")?).map(Pattern::Root)
}

impl AllowedRepos {
    /// Parse `allowed_repos`. Every bad pattern is named, each as one problem.
    pub fn parse(written: &[String]) -> Result<Self, Vec<String>> {
        let mut problems = Vec::new();
        let mut patterns = Vec::new();
        for text in written {
            match pattern(text) {
                Some(p) => patterns.push(p),
                None => problems.push(format!(
                    "[policy] allowed_repos: {text:?} is not \"github:<owner>/<name>\", \"github:<owner>/*\" or \"root:<full commit id>\""
                )),
            }
        }
        if problems.is_empty() {
            Ok(AllowedRepos {
                written: written.to_vec(),
                patterns,
            })
        } else {
            Err(problems)
        }
    }

    /// The patterns as written.
    pub fn written(&self) -> &[String] {
        &self.written
    }

    /// Whether a run from `repository_id` may be submitted.
    pub fn check(&self, repository_id: Option<&str>) -> Result<(), Denied> {
        if self.patterns.is_empty() {
            return Ok(());
        }
        let found = repository_id.and_then(identity);
        let allowed = found.as_ref().is_some_and(|id| {
            self.patterns.iter().any(|p| match (p, id) {
                (
                    Pattern::Github { owner, name },
                    Pattern::Github {
                        owner: o,
                        name: Some(n),
                    },
                ) => owner == o && name.as_ref().is_none_or(|name| name == n),
                (Pattern::Root(c), Pattern::Root(r)) => c == r,
                _ => false,
            })
        });
        if allowed {
            Ok(())
        } else {
            Err(Denied {
                repository_id: repository_id.map(str::to_owned),
                allowed: self.written.clone(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOT: &str = "0123456789abcdef0123456789abcdef01234567";

    fn policy(patterns: &[&str]) -> AllowedRepos {
        AllowedRepos::parse(&patterns.iter().map(|p| p.to_string()).collect::<Vec<_>>()).unwrap()
    }

    #[test]
    fn no_pattern_allows_every_run_as_before() {
        let open = AllowedRepos::default();
        assert_eq!(open, policy(&[]));
        assert!(open.written().is_empty());
        for id in [
            Some("github:a/b"),
            Some("root:x"),
            Some(""),
            Some("anything"),
            None,
        ] {
            assert_eq!(open.check(id), Ok(()), "{id:?}");
        }
    }

    #[test]
    fn an_exact_repository_matches_only_itself() {
        let p = policy(&["github:my-org/specific-repo"]);
        assert_eq!(p.check(Some("github:my-org/specific-repo")), Ok(()));
        for other in [
            "github:my-org/other",
            "github:my-org/specific-repo2",
            "github:my-org/specific-rep",
            "github:other-org/specific-repo",
            "github:my-org-x/specific-repo",
        ] {
            assert!(p.check(Some(other)).is_err(), "{other}");
        }
    }

    #[test]
    fn an_owner_wildcard_matches_every_name_of_that_owner_only() {
        let p = policy(&["github:my-org/*"]);
        for id in ["github:my-org/a", "github:my-org/repo.name_x-1"] {
            assert_eq!(p.check(Some(id)), Ok(()), "{id}");
        }
        for id in [
            "github:other/a",
            "github:my-org2/a",
            "github:my/org/a",
            "github:my-org/a/b",
            "github:my-org/",
            "github:my-org/*",
            "github:my-org:x/a",
        ] {
            assert!(p.check(Some(id)).is_err(), "{id}");
        }
    }

    #[test]
    fn case_and_one_git_ending_do_not_matter() {
        let p = policy(&["github:My-Org/Repo"]);
        for id in [
            "github:my-org/repo",
            "github:MY-ORG/REPO",
            "github:my-org/repo.git",
            "github:my-org/Repo.GIT",
        ] {
            assert_eq!(p.check(Some(id)), Ok(()), "{id}");
        }
        assert!(p.check(Some("github:my-org/repo.git.git")).is_err());
        // A pattern written with the ending means the same repository.
        let written = policy(&["github:my-org/Repo.git"]);
        assert_eq!(written.check(Some("github:my-org/repo")), Ok(()));
        assert_eq!(written.check(Some("github:my-org/repo.git")), Ok(()));
        assert!(written.check(Some("github:my-org/repo.git.git")).is_err());
        assert!(p.check(Some("github:my-org/.git")).is_err());
        // A name that is only `.git` names only itself.
        let bare = policy(&["github:o/.git"]);
        assert_eq!(bare.check(Some("github:o/.git")), Ok(()));
        assert!(bare.check(Some("github:o/git")).is_err());
        assert!(bare.check(Some("github:o/x.git")).is_err());
        let upper = policy(&[&format!("root:{}", ROOT.to_ascii_uppercase())]);
        assert_eq!(upper.check(Some(&format!("root:{ROOT}"))), Ok(()));
    }

    #[test]
    fn a_restricted_policy_refuses_what_it_cannot_name() {
        let p = policy(&["github:my-org/*"]);
        for id in [
            None,
            Some(""),
            Some("github:"),
            Some("github:/a"),
            Some("github:my-org"),
            Some("github:my-org/."),
            Some("github:my-org/.."),
            Some("github:my-org/a b"),
            Some("github:my-org/ä"),
            Some("GITHUB:my-org/a"),
            Some(" github:my-org/a"),
            Some("gitlab:my-org/a"),
            Some("my-org/a"),
            Some(&format!("root:{ROOT}")),
        ] {
            let denied = p.check(id).unwrap_err();
            assert_eq!(denied.repository_id.as_deref(), id);
            assert_eq!(denied.allowed, ["github:my-org/*"]);
        }
    }

    #[test]
    fn a_root_pattern_names_one_repository_without_an_origin() {
        let sha256 = "ab".repeat(32);
        let p = policy(&[&format!("root:{ROOT}"), &format!("root:{sha256}")]);
        assert_eq!(p.check(Some(&format!("root:{ROOT}"))), Ok(()));
        assert_eq!(p.check(Some(&format!("root:{sha256}"))), Ok(()));
        for id in [
            format!("root:{}", &ROOT[..39]),
            format!("root:{ROOT}0"),
            format!("root:{}", ROOT.replace('0', "g")),
            "root:".into(),
            "github:a/b".into(),
        ] {
            assert!(p.check(Some(&id)).is_err(), "{id}");
        }
    }

    #[test]
    fn bad_patterns_are_each_named_and_refuse_the_config() {
        for good in ["github:o/n", "github:o/*", "github:O.-_1/n.-_2"] {
            assert!(AllowedRepos::parse(&[good.to_string()]).is_ok(), "{good}");
        }
        let bad = [
            "",
            "*",
            "github:*/*",
            "github:*/n",
            "github:o",
            "github:o/",
            "github:/n",
            "github:o/n/x",
            "github:o/n*",
            "github:o/*x",
            "github:./n",
            "github:o/..",
            "github:o n/x",
            "gitlab:o/n",
            "GitHub:o/n",
            "root:",
            "root:abc",
            "root:*",
            "o/n",
        ];
        let mut written: Vec<String> = bad.iter().map(|s| s.to_string()).collect();
        written.insert(0, "github:o/n".into());
        let problems = AllowedRepos::parse(&written).unwrap_err();
        assert_eq!(problems.len(), bad.len());
        for (problem, text) in problems.iter().zip(bad) {
            assert_eq!(
                problem,
                &format!("[policy] allowed_repos: {text:?} is not \"github:<owner>/<name>\", \"github:<owner>/*\" or \"root:<full commit id>\"")
            );
        }
    }

    #[test]
    fn a_refusal_names_the_repository_and_the_policy() {
        let p = policy(&["github:a/b", "github:c/*"]);
        assert_eq!(p.written(), ["github:a/b", "github:c/*"]);
        assert_eq!(
            p.check(Some("github:x/y")).unwrap_err().to_string(),
            "repository \"github:x/y\" is not in [policy] allowed_repos (github:a/b, github:c/*); nothing was submitted"
        );
        assert_eq!(
            p.check(None).unwrap_err().to_string(),
            "this source has no repository identity (not in Git, or no origin and no commit), and [policy] allowed_repos admits only github:a/b, github:c/*; nothing was submitted"
        );
        // Several patterns: any one of them admits.
        assert_eq!(p.check(Some("github:a/b")), Ok(()));
        assert_eq!(p.check(Some("github:c/z")), Ok(()));
        assert!(p.check(Some("github:a/z")).is_err());
    }
}
