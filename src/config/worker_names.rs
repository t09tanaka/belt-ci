//! Worker display names: the alias a person reads beside a worker's id.
//!
//! The id is what the coordinator, the cost history, the identity tombstones
//! and every worker record are keyed by, and it never changes. A display name
//! (`display_name` in `[[workers]]`, `local_worker_display_name` in
//! `[coordinator]`) only changes what is shown and what a command may be
//! given to name the worker. Pure: validation, lookup, labels and the rename
//! decision.

use crate::ids::WorkerId;

/// One worker as names see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Named {
    /// `None` only for the local worker when its id is not known (the user
    /// configuration read on its own: the id comes from `belt init`).
    pub id: Option<String>,
    pub display_name: Option<String>,
    /// The parent's own worker (`[coordinator]`), not a `[[workers]]` entry.
    pub local: bool,
}

/// What `workers rename` decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rename {
    /// The worker's id, unchanged.
    pub id: String,
    pub local: bool,
    /// What the worker was shown as before: its display name, else its id.
    pub previous_name: String,
    /// The display name to keep; `None`: the new name is the id itself, so
    /// the alias is removed.
    pub display_name: Option<String>,
    /// The configuration has to change (false: it already says this).
    pub changed: bool,
}

/// A display name follows the worker id rules: `[A-Za-z0-9._-]{1,128}`, not
/// starting with `.` and without `..`.
pub fn check_display_name(name: &str) -> Result<(), String> {
    WorkerId::parse(name)
        .map(drop)
        .map_err(|e| format!("display name {name:?}: {e}"))
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WorkerNames {
    workers: Vec<Named>,
}

/// How a message names a worker.
fn who(n: &Named) -> String {
    match (&n.id, n.local) {
        (Some(id), false) => format!("worker {id}"),
        (Some(id), true) => format!("the local worker {id}"),
        (None, _) => "the local worker".into(),
    }
}

impl WorkerNames {
    pub fn new(workers: Vec<Named>) -> Self {
        Self { workers }
    }

    /// Another worker than the one at `skip` whose id or display name is
    /// `name`.
    fn taken(&self, skip: usize, name: &str) -> Option<&Named> {
        self.workers.iter().enumerate().find_map(|(i, n)| {
            (i != skip
                && (n.id.as_deref() == Some(name) || n.display_name.as_deref() == Some(name)))
            .then_some(n)
        })
    }

    /// Every display name that is not a valid name or that is another
    /// worker's id or display name. A display name equal to its own id is
    /// allowed (it changes nothing).
    pub fn problems(&self) -> Vec<String> {
        let mut out = Vec::new();
        for (i, n) in self.workers.iter().enumerate() {
            let Some(name) = n.display_name.as_deref() else {
                continue;
            };
            if let Err(e) = check_display_name(name) {
                out.push(format!("{}: {e}", who(n)));
            } else if let Some(other) = self.taken(i, name) {
                out.push(format!(
                    "{}: display name {name:?} is already the name of {}",
                    who(n),
                    who(other)
                ));
            }
        }
        out
    }

    /// The worker `target` names, with its place: an id first, then a
    /// display name.
    fn find(&self, target: &str) -> Option<(usize, &Named)> {
        let mut all = self.workers.iter().enumerate();
        all.clone()
            .find(|(_, n)| n.id.as_deref() == Some(target))
            .or_else(|| all.find(|(_, n)| n.display_name.as_deref() == Some(target)))
    }

    /// The worker `target` names: an id first, then a display name.
    pub fn resolve(&self, target: &str) -> Option<&Named> {
        self.find(target).map(|(_, n)| n)
    }

    /// The id `target` names, or `target` itself when no worker is named so
    /// (the command then says what it says about an unknown worker).
    pub fn canonical<'a>(&'a self, target: &'a str) -> &'a str {
        self.resolve(target)
            .and_then(|n| n.id.as_deref())
            .unwrap_or(target)
    }

    /// What a person reads for the worker `id`: its display name, else the id.
    pub fn label<'a>(&'a self, id: &'a str) -> &'a str {
        self.workers
            .iter()
            .find(|n| n.id.as_deref() == Some(id))
            .and_then(|n| n.display_name.as_deref())
            .unwrap_or(id)
    }

    /// Display names by id, for the workers that have one.
    pub fn display_names(&self) -> std::collections::BTreeMap<String, String> {
        self.workers
            .iter()
            .filter_map(|n| Some((n.id.clone()?, n.display_name.clone()?)))
            .collect()
    }

    /// Give the worker `target` names the display name `new_name`.
    pub fn rename(&self, target: &str, new_name: &str) -> Result<Rename, String> {
        let (index, named) = self
            .find(target)
            .ok_or_else(|| format!("no worker is named {target:?}"))?;
        let id = named
            .id
            .clone()
            .ok_or_else(|| "the local worker's id is not known; run belt init first".to_string())?;
        check_display_name(new_name)?;
        if let Some(other) = self.taken(index, new_name) {
            return Err(format!(
                "{new_name:?} is already the name of {}; choose another name",
                who(other)
            ));
        }
        let display_name = (new_name != id).then(|| new_name.to_string());
        Ok(Rename {
            previous_name: named.display_name.clone().unwrap_or_else(|| id.clone()),
            changed: display_name != named.display_name,
            id,
            local: named.local,
            display_name,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn remote(id: &str, display: Option<&str>) -> Named {
        Named {
            id: Some(id.into()),
            display_name: display.map(Into::into),
            local: false,
        }
    }

    fn local(id: Option<&str>, display: Option<&str>) -> Named {
        Named {
            id: id.map(Into::into),
            display_name: display.map(Into::into),
            local: true,
        }
    }

    fn names(workers: Vec<Named>) -> WorkerNames {
        WorkerNames::new(workers)
    }

    #[test]
    fn display_names_follow_the_worker_id_rules() {
        assert_eq!(check_display_name("studio-1"), Ok(()));
        assert_eq!(check_display_name("mini_1.b"), Ok(()));
        let rule = "name must be 1..=128 characters of [A-Za-z0-9._-], not start with `.`, and not contain `..`";
        for bad in ["", "a b", ".hidden", "a..b", "a/b", "tab\t", "\u{7}"] {
            let expected = format!("display name {bad:?}: {rule}");
            assert_eq!(check_display_name(bad), Err(expected));
        }
        assert!(check_display_name(&"a".repeat(128)).is_ok());
        assert!(check_display_name(&"a".repeat(129)).is_err());
    }

    #[test]
    fn workers_are_described_by_id_and_place() {
        assert_eq!(who(&remote("worker-a", None)), "worker worker-a");
        assert_eq!(who(&local(Some("mac"), None)), "the local worker mac");
        assert_eq!(who(&local(None, None)), "the local worker");
    }

    #[test]
    fn distinct_and_own_display_names_have_no_problem() {
        let n = names(vec![
            local(Some("mac"), Some("studio-1")),
            remote("worker-a", Some("mini-1")),
            remote("worker-b", Some("worker-b")),
            remote("worker-c", None),
        ]);
        assert_eq!(n.problems(), Vec::<String>::new());
    }

    #[test]
    fn a_display_name_must_be_valid_and_not_another_workers_name() {
        let n = names(vec![
            remote("worker-a", Some("a b")),
            remote("worker-b", Some("worker-c")),
            remote("worker-c", Some("mini-1")),
            local(None, Some("mini-1")),
        ]);
        assert_eq!(
            n.problems(),
            [
                "worker worker-a: display name \"a b\": name must be 1..=128 characters of [A-Za-z0-9._-], not start with `.`, and not contain `..`".to_string(),
                "worker worker-b: display name \"worker-c\" is already the name of worker worker-c".into(),
                "worker worker-c: display name \"mini-1\" is already the name of the local worker".into(),
                "the local worker: display name \"mini-1\" is already the name of worker worker-c".into(),
            ]
        );
    }

    #[test]
    fn a_target_is_an_id_before_a_display_name() {
        let n = names(vec![
            remote("worker-a", Some("worker-b")),
            remote("worker-b", None),
            local(Some("mac"), Some("studio-1")),
            local(None, Some("orphan")),
        ]);
        assert_eq!(
            n.resolve("worker-b").unwrap().id.as_deref(),
            Some("worker-b")
        );
        assert_eq!(n.resolve("studio-1").unwrap().id.as_deref(), Some("mac"));
        assert_eq!(n.resolve("nobody"), None);
        assert_eq!(n.canonical("studio-1"), "mac");
        assert_eq!(n.canonical("worker-a"), "worker-a");
        assert_eq!(n.canonical("nobody"), "nobody");
        // A local worker whose id is not known names nothing.
        assert_eq!(n.canonical("orphan"), "orphan");
    }

    #[test]
    fn a_label_is_the_display_name_else_the_id() {
        let n = names(vec![
            remote("worker-a", Some("mini-1")),
            remote("worker-b", None),
            local(None, Some("orphan")),
        ]);
        assert_eq!(n.label("worker-a"), "mini-1");
        assert_eq!(n.label("worker-b"), "worker-b");
        assert_eq!(n.label("gone"), "gone");
        assert_eq!(n.label("mini-1"), "mini-1");
        assert_eq!(
            n.display_names(),
            [("worker-a".to_string(), "mini-1".to_string())].into()
        );
    }

    #[test]
    fn rename_sets_replaces_and_clears_the_display_name() {
        let n = names(vec![
            local(Some("mac"), None),
            remote("worker-a", Some("mini-1")),
        ]);
        assert_eq!(
            n.rename("mac", "studio-1"),
            Ok(Rename {
                id: "mac".into(),
                local: true,
                previous_name: "mac".into(),
                display_name: Some("studio-1".into()),
                changed: true,
            })
        );
        assert_eq!(
            n.rename("mini-1", "mini-2"),
            Ok(Rename {
                id: "worker-a".into(),
                local: false,
                previous_name: "mini-1".into(),
                display_name: Some("mini-2".into()),
                changed: true,
            })
        );
        // The id itself removes the alias.
        assert_eq!(
            n.rename("mini-1", "worker-a"),
            Ok(Rename {
                id: "worker-a".into(),
                local: false,
                previous_name: "mini-1".into(),
                display_name: None,
                changed: true,
            })
        );
        // The name it already has changes nothing.
        assert!(!n.rename("worker-a", "mini-1").unwrap().changed);
        assert!(!n.rename("mac", "mac").unwrap().changed);
    }

    #[test]
    fn rename_refuses_unknown_invalid_and_taken_names() {
        let n = names(vec![
            local(Some("mac"), Some("studio-1")),
            remote("worker-a", Some("mini-1")),
            remote("worker-b", None),
        ]);
        assert_eq!(
            n.rename("nobody", "x"),
            Err("no worker is named \"nobody\"".into())
        );
        assert!(n
            .rename("worker-b", "a b")
            .unwrap_err()
            .starts_with("display name \"a b\""));
        assert_eq!(
            n.rename("worker-b", "worker-a"),
            Err("\"worker-a\" is already the name of worker worker-a; choose another name".into())
        );
        assert_eq!(
            n.rename("worker-b", "studio-1"),
            Err(
                "\"studio-1\" is already the name of the local worker mac; choose another name"
                    .into()
            )
        );
        assert_eq!(
            n.rename("worker-a", "mac"),
            Err("\"mac\" is already the name of the local worker mac; choose another name".into())
        );
        let unknown = names(vec![local(None, Some("studio-1"))]);
        assert_eq!(
            unknown.rename("studio-1", "studio-2"),
            Err("the local worker's id is not known; run belt init first".into())
        );
    }
}
