//! What `belt ci`, `belt exec` and `belt wait` say about a task that was
//! placed again because the lease of its attempt ran out: once for each
//! time it happened. The attempt did not fail by its own result, the
//! infrastructure lost it, so the reader is told instead of a task that
//! only starts over.

use super::stall_notice::named;
use crate::ids::TaskId;
use std::collections::BTreeMap;

/// One task as the reader sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Watched<'a> {
    pub task_id: &'a TaskId,
    /// The task of the plan it is, when there is one.
    pub name: Option<&'a str>,
    /// How often it was placed again for a lease that ran out, and the word
    /// of the last loss (`lease_lost_before_start`, `lease_lost_while_running`),
    /// and the generation the task is placed as then.
    pub replaced: Option<(u32, &'a str, u64)>,
}

/// The lines to print now, each with `prefix` (`belt ci`), for `tasks`: one
/// for each time a task was placed again that was not said yet. `said` is
/// how often each task was said.
pub fn lease_notices(
    prefix: &str,
    said: &mut BTreeMap<TaskId, u32>,
    tasks: &[Watched],
) -> Vec<String> {
    let mut lines = Vec::new();
    for task in tasks {
        let Some((count, last, generation)) = task.replaced else {
            continue;
        };
        if said.get(task.task_id).is_some_and(|&n| n >= count) {
            continue;
        }
        let why = if last == crate::coordinator::policy::LeaseLoss::WhileRunning.word() {
            "its lease ran out while the command was running (the worker lost its coordinator)"
        } else {
            "its lease ran out before the command started (no renewal reached the worker)"
        };
        lines.push(format!(
            "{prefix}: {} is placed again, as attempt {}: {why}",
            named(task.task_id, task.name),
            generation
        ));
        said.insert(task.task_id.clone(), count);
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::policy::LeaseLoss;

    #[test]
    fn each_new_replacement_is_said_once_and_in_its_own_words() {
        let id = TaskId::generate();
        let w = |replaced| {
            vec![Watched {
                task_id: &id,
                name: Some("ci.yml/test"),
                replaced,
            }]
        };
        let mut said = BTreeMap::new();
        assert!(lease_notices("belt ci", &mut said, &w(None)).is_empty());
        let one = w(Some((1, LeaseLoss::BeforeStart.word(), 2)));
        let lines = lease_notices("belt ci", &mut said, &one);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].starts_with("belt ci: ci.yml/test ("), "{lines:?}");
        assert!(
            lines[0].contains(") is placed again, as attempt 2: "),
            "{lines:?}"
        );
        assert!(lines[0].contains("before the command started"), "{lines:?}");
        // Seen again: nothing more.
        assert!(lease_notices("belt ci", &mut said, &one).is_empty());
        let two = w(Some((2, LeaseLoss::WhileRunning.word(), 4)));
        let lines = lease_notices("belt ci", &mut said, &two);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("as attempt 4"), "{lines:?}");
        assert!(
            lines[0].contains("while the command was running"),
            "{lines:?}"
        );
    }
}
