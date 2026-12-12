//! Worker display names: the alias a person reads beside a worker's id.
//!
//! The id is what the coordinator, the cost history, the identity tombstones
//! and every worker record are keyed by, and it never changes. A display name
//! (`display_name` in `[[workers]]`, `local_worker_display_name` in
//! `[coordinator]`) only changes what is shown and what a command may be
//! given to name the worker. Pure: validation, lookup, labels and the rename
//! decision.

use crate::ids::{is_generated_worker_id, WorkerId};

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
/// starting with `.` and without `..`. It may not have the form of a
/// generated id (`wrk_<ULID>`): such a name is read as an id.
pub fn check_display_name(name: &str) -> Result<(), String> {
    WorkerId::parse(name).map_err(|e| format!("display name {name:?}: {e}"))?;
    if is_generated_worker_id(name) {
        return Err(format!(
            "display name {name:?} has the form of a generated worker id (wrk_<ULID>); choose another name"
        ));
    }
    Ok(())
}

/// What `workers add <name>` adds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddTarget {
    /// A registered worker, named by its id or display name: added again
    /// under that id.
    Registered(String),
    /// The local worker; it is not added as a worker of its own.
    Local,
    /// `name` has the form of a generated id: that id, without a display
    /// name (a worker whose id is known, such as an initialized member).
    Id(String),
    /// A new worker: it gets a generated id and `name` as its display name.
    New,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WorkerNames {
    workers: Vec<Named>,
}

/// How a message names a worker: by its display name, with the id beside
/// it when the two differ.
fn who(n: &Named) -> String {
    let place = if n.local {
        "the local worker"
    } else {
        "worker"
    };
    match (&n.id, &n.display_name) {
        (Some(id), Some(shown)) if shown != id => format!("{place} {shown} ({id})"),
        (Some(id), _) => format!("{place} {id}"),
        (None, Some(shown)) => format!("{place} {shown}"),
        (None, None) => place.into(),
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
            // The display name is the problem: the worker is named by its id.
            let subject = who(&Named {
                display_name: None,
                ..n.clone()
            });
            if n.id.as_deref() == Some(name) {
                continue;
            }
            if let Err(e) = check_display_name(name) {
                out.push(format!("{subject}: {e}"));
            } else if let Some(other) = self.taken(i, name) {
                out.push(format!(
                    "{subject}: display name {name:?} is already the name of {}",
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

    /// What `workers add <name>` adds: a worker `name` already names (by id
    /// first, then display name), else a new one.
    pub fn add_target(&self, name: &str) -> AddTarget {
        match self.resolve(name) {
            Some(Named {
                id: Some(id),
                local: false,
                ..
            }) => AddTarget::Registered(id.clone()),
            Some(_) => AddTarget::Local,
            None if is_generated_worker_id(name) => AddTarget::Id(name.into()),
            None => AddTarget::New,
        }
    }

    /// Whether a worker not registered yet may be registered as `id`, shown
    /// as `display_name`: neither may already name another worker. A
    /// registered worker with this id is the same worker; the local worker
    /// never is.
    pub fn claim(&self, id: &str, display_name: Option<&str>) -> Result<(), String> {
        let other = |name: &str| {
            self.workers.iter().find(|n| {
                (n.local || n.id.as_deref() != Some(id))
                    && (n.id.as_deref() == Some(name) || n.display_name.as_deref() == Some(name))
            })
        };
        if let Some(other) = other(id) {
            return Err(format!(
                "{id:?} is already the name of {}; choose another name",
                who(other)
            ));
        }
        let Some(shown) = display_name.filter(|shown| *shown != id) else {
            return Ok(());
        };
        check_display_name(shown)?;
        match other(shown) {
            Some(other) => Err(format!(
                "{shown:?} is already the name of {}; choose another name",
                who(other)
            )),
            None => Ok(()),
        }
    }

    /// Give the worker `target` names the display name `new_name`. Only the
    /// worker's own id removes the display name; any other name replaces it.
    pub fn rename(&self, target: &str, new_name: &str) -> Result<Rename, String> {
        let (index, named) = self
            .find(target)
            .ok_or_else(|| format!("no worker is named {target:?}"))?;
        let id = named
            .id
            .clone()
            .ok_or_else(|| "the local worker's id is not known; run belt init first".to_string())?;
        if new_name != id {
            check_display_name(new_name)?;
        }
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
    fn workers_are_described_by_display_name_with_a_different_id() {
        assert_eq!(
            who(&remote("wrk_1", Some("mini-1"))),
            "worker mini-1 (wrk_1)"
        );
        assert_eq!(
            who(&local(Some("wrk_2"), Some("studio"))),
            "the local worker studio (wrk_2)"
        );
        assert_eq!(who(&remote("mini", Some("mini"))), "worker mini");
        assert_eq!(who(&local(None, Some("studio"))), "the local worker studio");
    }

    fn generated() -> String {
        WorkerId::generate().to_string()
    }

    #[test]
    fn a_display_name_may_not_look_like_a_generated_id() {
        let id = generated();
        assert_eq!(
            check_display_name(&id),
            Err(format!("display name {id:?} has the form of a generated worker id (wrk_<ULID>); choose another name"))
        );
        assert_eq!(check_display_name("wrk_mini"), Ok(()));
        // Its own id is no problem: it changes nothing.
        assert_eq!(
            names(vec![remote(&id, Some(&id))]).problems(),
            Vec::<String>::new()
        );
        let n = names(vec![remote("worker-a", Some(&id))]);
        assert_eq!(
            n.problems(),
            [format!("worker worker-a: display name {id:?} has the form of a generated worker id (wrk_<ULID>); choose another name")]
        );
    }

    #[test]
    fn add_targets_a_registered_worker_the_local_one_an_id_or_a_new_one() {
        let a = generated();
        let n = names(vec![
            local(Some("mac"), Some("studio")),
            remote(&a, Some("mini-1")),
            remote("legacy", None),
        ]);
        assert_eq!(n.add_target("mini-1"), AddTarget::Registered(a.clone()));
        assert_eq!(n.add_target(&a), AddTarget::Registered(a.clone()));
        assert_eq!(
            n.add_target("legacy"),
            AddTarget::Registered("legacy".into())
        );
        assert_eq!(n.add_target("studio"), AddTarget::Local);
        assert_eq!(n.add_target("mac"), AddTarget::Local);
        let b = generated();
        assert_eq!(n.add_target(&b), AddTarget::Id(b.clone()));
        assert_eq!(n.add_target("mini-2"), AddTarget::New);
        let unknown = names(vec![local(None, Some("studio"))]);
        assert_eq!(unknown.add_target("studio"), AddTarget::Local);
    }

    #[test]
    fn a_claim_refuses_names_of_other_workers() {
        let a = generated();
        let n = names(vec![
            local(Some("mac"), Some("studio")),
            remote(&a, Some("mini-1")),
            remote("legacy", None),
            local(None, Some("orphan")),
        ]);
        let b = generated();
        assert_eq!(n.claim(&b, Some("mini-2")), Ok(()));
        assert_eq!(n.claim(&b, None), Ok(()));
        assert_eq!(n.claim("fresh", Some("fresh")), Ok(()));
        // Its own names are no conflict: a registered worker added again.
        assert_eq!(n.claim(&a, Some("mini-1")), Ok(()));
        assert_eq!(n.claim("legacy", Some("old")), Ok(()));
        assert_eq!(
            n.claim(&b, Some("mini-1")),
            Err(format!(
                "\"mini-1\" is already the name of worker mini-1 ({a}); choose another name"
            ))
        );
        assert_eq!(
            n.claim(&b, Some("legacy")),
            Err("\"legacy\" is already the name of worker legacy; choose another name".into())
        );
        assert_eq!(
            n.claim(&b, Some("studio")),
            Err("\"studio\" is already the name of the local worker studio (mac); choose another name".into())
        );
        assert_eq!(
            n.claim(&b, Some("orphan")),
            Err(
                "\"orphan\" is already the name of the local worker orphan; choose another name"
                    .into()
            )
        );
        assert_eq!(
            n.claim("mini-1", None),
            Err(format!(
                "\"mini-1\" is already the name of worker mini-1 ({a}); choose another name"
            ))
        );
        assert_eq!(
            n.claim("mac", Some("x")),
            Err(
                "\"mac\" is already the name of the local worker studio (mac); choose another name"
                    .into()
            )
        );
        assert!(n
            .claim(&b, Some("a b"))
            .unwrap_err()
            .starts_with("display name \"a b\""));
        assert!(n.claim(&b, Some(&generated())).is_err());
    }

    #[test]
    fn a_generated_id_worker_keeps_its_name_unless_renamed_to_its_id() {
        let a = generated();
        let n = names(vec![remote(&a, Some("mini-1"))]);
        let renamed = n.rename("mini-1", "mini-2").unwrap();
        assert_eq!(renamed.display_name.as_deref(), Some("mini-2"));
        assert_eq!(renamed.id, a);
        // Only the id itself clears it, though the id is no valid display name.
        let cleared = n.rename("mini-1", &a).unwrap();
        assert_eq!(cleared.display_name, None);
        assert!(cleared.changed);
        assert!(n.rename("mini-1", &generated()).is_err());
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
                "worker worker-b: display name \"worker-c\" is already the name of worker mini-1 (worker-c)".into(),
                "worker worker-c: display name \"mini-1\" is already the name of the local worker mini-1".into(),
                "the local worker: display name \"mini-1\" is already the name of worker mini-1 (worker-c)".into(),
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
            Err(
                "\"worker-a\" is already the name of worker mini-1 (worker-a); choose another name"
                    .into()
            )
        );
        assert_eq!(
            n.rename("worker-b", "studio-1"),
            Err(
                "\"studio-1\" is already the name of the local worker studio-1 (mac); choose another name"
                    .into()
            )
        );
        assert_eq!(
            n.rename("worker-a", "mac"),
            Err("\"mac\" is already the name of the local worker studio-1 (mac); choose another name".into())
        );
        let unknown = names(vec![local(None, Some("studio-1"))]);
        assert_eq!(
            unknown.rename("studio-1", "studio-2"),
            Err("the local worker's id is not known; run belt init first".into())
        );
    }
}
