//! What `belt ci plan --placement` shows: for every task of a plan, the
//! members that would take it and, for each member that would not, why and
//! what to change. Pure: the owner gathers the answers with the decision code
//! of placement (`coordinator::policy::capability_unmet`), and this module
//! only counts and writes them.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// How a member of the group stood when the owner looked at it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberState {
    /// It answered with a measured capability report: its answers count.
    Measured,
    /// It did not answer the owner's look (not connected, or silent).
    Offline,
    /// It answered without a capability report placement can read: its
    /// profile is not measured yet.
    NotMeasured,
    /// It takes no new work until it is resumed.
    Draining,
}

impl MemberState {
    fn describe(self) -> &'static str {
        match self {
            MemberState::Measured => "measured",
            MemberState::Offline => "offline (did not answer)",
            MemberState::NotMeasured => "not measured yet (no capability report)",
            MemberState::Draining => "draining (takes no new work)",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub name: String,
    pub state: MemberState,
}

/// What one measured member said of one task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "answer", rename_all = "snake_case")]
pub enum Answer {
    Accepts,
    /// Placement leaves the member out: `reasons` as placement records them
    /// (with the fix), and the tools of the task this member has no measured
    /// version of (a probe that gave no answer, which refuses too).
    Refuses {
        reasons: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        not_measured: Vec<String>,
    },
    /// The member did not answer the toolchain question in time: no answer,
    /// not a refusal.
    NoAnswer,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Verdict {
    pub member: String,
    #[serde(flatten)]
    pub answer: Answer,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskPlacement {
    pub task: String,
    /// Why the task is never placed whoever answers (no member resolves its
    /// toolchains): the run would mark it unplaceable before any placement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
    /// One per measured member, in member order.
    pub verdicts: Vec<Verdict>,
}

impl TaskPlacement {
    /// The members that would take the task.
    pub fn placeable_on(&self) -> Vec<&str> {
        if self.refused.is_some() {
            return Vec::new();
        }
        self.verdicts
            .iter()
            .filter(|v| v.answer == Answer::Accepts)
            .map(|v| v.member.as_str())
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Placement {
    pub schema_version: u32,
    pub members: Vec<Member>,
    pub tasks: Vec<TaskPlacement>,
}

/// The counts and the distinct fixes of a [`Placement`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Summary {
    pub placeable: usize,
    pub unplaceable: usize,
    /// Of the unplaceable tasks, those a member that was not evaluated
    /// (offline, not measured, draining, or silent on the toolchain
    /// question) might still take.
    pub undecided: usize,
    /// Per member, every distinct reason it refused a task for, in first
    /// seen order.
    pub fixes: BTreeMap<String, Vec<String>>,
    /// Every distinct reason a task is refused whoever answers.
    pub refusals: Vec<String>,
}

fn push_new(list: &mut Vec<String>, line: &str) {
    if !list.iter().any(|l| l == line) {
        list.push(line.to_string());
    }
}

/// Whether some member was not evaluated for `task`.
fn undecided(placement: &Placement, task: &TaskPlacement) -> bool {
    task.refused.is_none()
        && (placement
            .members
            .iter()
            .any(|m| m.state != MemberState::Measured)
            || task.verdicts.iter().any(|v| v.answer == Answer::NoAnswer))
}

pub fn summarize(placement: &Placement) -> Summary {
    let mut summary = Summary {
        placeable: 0,
        unplaceable: 0,
        undecided: 0,
        fixes: BTreeMap::new(),
        refusals: Vec::new(),
    };
    for task in &placement.tasks {
        if task.placeable_on().is_empty() {
            summary.unplaceable += 1;
            if undecided(placement, task) {
                summary.undecided += 1;
            }
        } else {
            summary.placeable += 1;
        }
        if let Some(why) = &task.refused {
            push_new(&mut summary.refusals, why);
        }
        for verdict in &task.verdicts {
            if let Answer::Refuses {
                reasons,
                not_measured,
            } = &verdict.answer
            {
                let fixes = summary.fixes.entry(verdict.member.clone()).or_default();
                for tool in not_measured {
                    push_new(fixes, &not_measured_line(tool));
                }
                for reason in reasons {
                    push_new(fixes, reason);
                }
            }
        }
    }
    summary
}

fn not_measured_line(tool: &str) -> String {
    format!("{tool} is not measured on this member (its probe gave no answer)")
}

pub fn render_text(placement: &Placement) -> String {
    let mut lines = Vec::new();
    for member in &placement.members {
        if member.state != MemberState::Measured {
            lines.push(format!(
                "member {}: {}",
                member.name,
                member.state.describe()
            ));
        }
    }
    for task in &placement.tasks {
        let on = task.placeable_on();
        if on.is_empty() {
            lines.push(format!("task {}: UNPLACEABLE", task.task));
        } else {
            lines.push(format!(
                "task {}: placeable on: {}",
                task.task,
                on.join(", ")
            ));
        }
        if let Some(why) = &task.refused {
            lines.push(format!("  no member resolves it: {why}"));
            continue;
        }
        for verdict in &task.verdicts {
            match &verdict.answer {
                Answer::Accepts => {}
                Answer::NoAnswer => lines.push(format!(
                    "  {}: did not answer the toolchain question in time",
                    verdict.member
                )),
                Answer::Refuses {
                    reasons,
                    not_measured,
                } => {
                    lines.push(format!("  {}: refuses", verdict.member));
                    for tool in not_measured {
                        lines.push(format!("    - {}", not_measured_line(tool)));
                    }
                    for reason in reasons {
                        lines.push(format!("    - {reason}"));
                    }
                }
            }
        }
    }
    let summary = summarize(placement);
    lines.push(format!(
        "{} placeable, {} unplaceable",
        summary.placeable, summary.unplaceable
    ));
    if summary.undecided > 0 {
        lines.push(format!(
            "{} of the unplaceable tasks were not asked of every member (see the members above)",
            summary.undecided
        ));
    }
    for (member, fixes) in &summary.fixes {
        lines.push(format!("to fix on {member}:"));
        lines.extend(fixes.iter().map(|fix| format!("  - {fix}")));
    }
    if !summary.refusals.is_empty() {
        lines.push("refused whoever answers:".into());
        lines.extend(summary.refusals.iter().map(|why| format!("  - {why}")));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(name: &str, state: MemberState) -> Member {
        Member {
            name: name.into(),
            state,
        }
    }
    fn accepts(member: &str) -> Verdict {
        Verdict {
            member: member.into(),
            answer: Answer::Accepts,
        }
    }
    fn refuses(member: &str, reasons: &[&str], not_measured: &[&str]) -> Verdict {
        Verdict {
            member: member.into(),
            answer: Answer::Refuses {
                reasons: reasons.iter().map(|r| r.to_string()).collect(),
                not_measured: not_measured.iter().map(|r| r.to_string()).collect(),
            },
        }
    }
    fn task(name: &str, verdicts: Vec<Verdict>) -> TaskPlacement {
        TaskPlacement {
            task: name.into(),
            refused: None,
            verdicts,
        }
    }
    /// Two measured members and one offline: `lint` goes anywhere, `test`
    /// only to `studio`, `app` nowhere (dart is missing on both, and flutter
    /// is not measured on `mini`), `web` is refused whoever answers.
    fn fixture() -> Placement {
        Placement {
            schema_version: 1,
            members: vec![
                member("mini", MemberState::Measured),
                member("old", MemberState::Offline),
                member("studio", MemberState::Measured),
            ],
            tasks: vec![
                task("lint", vec![accepts("mini"), accepts("studio")]),
                task(
                    "test",
                    vec![
                        refuses("mini", &["node unavailable"], &[]),
                        accepts("studio"),
                    ],
                ),
                task(
                    "app",
                    vec![
                        refuses(
                            "mini",
                            &["dart unavailable", "node unavailable"],
                            &["flutter"],
                        ),
                        refuses("studio", &["dart unavailable"], &[]),
                    ],
                ),
                TaskPlacement {
                    task: "web".into(),
                    refused: Some("no worker resolves node 99".into()),
                    verdicts: vec![],
                },
            ],
        }
    }

    #[test]
    fn placeable_on_lists_the_accepting_members_unless_refused() {
        let p = fixture();
        assert_eq!(p.tasks[0].placeable_on(), ["mini", "studio"]);
        assert_eq!(p.tasks[1].placeable_on(), ["studio"]);
        assert!(p.tasks[2].placeable_on().is_empty());
        let mut refused = p.tasks[0].clone();
        refused.refused = Some("x".into());
        assert!(refused.placeable_on().is_empty());
    }

    #[test]
    fn summary_counts_and_deduplicates_fixes_per_member() {
        let s = summarize(&fixture());
        assert_eq!((s.placeable, s.unplaceable, s.undecided), (2, 2, 1));
        assert_eq!(
            s.fixes["mini"],
            [
                "node unavailable",
                "flutter is not measured on this member (its probe gave no answer)",
                "dart unavailable",
            ]
        );
        assert_eq!(s.fixes["studio"], ["dart unavailable"]);
        assert_eq!(s.refusals, ["no worker resolves node 99"]);
    }

    #[test]
    fn undecided_needs_an_unevaluated_member_or_a_silent_answer() {
        let mut p = fixture();
        p.members[1].state = MemberState::Measured;
        assert_eq!(summarize(&p).undecided, 0);
        p.tasks[2].verdicts[1].answer = Answer::NoAnswer;
        assert_eq!(summarize(&p).undecided, 1);
        for state in [MemberState::NotMeasured, MemberState::Draining] {
            let mut q = fixture();
            q.members[1].state = state;
            assert_eq!(summarize(&q).undecided, 1);
        }
    }

    #[test]
    fn no_unplaceable_task_when_every_task_has_a_member() {
        let mut p = fixture();
        p.tasks.truncate(2);
        let s = summarize(&p);
        assert_eq!((s.placeable, s.unplaceable, s.undecided), (2, 0, 0));
        assert_eq!(s.fixes.len(), 1);
        assert!(s.refusals.is_empty());
    }

    #[test]
    fn text_lists_each_task_then_the_summary() {
        let mut p = fixture();
        p.tasks[1].verdicts.push(Verdict {
            member: "late".into(),
            answer: Answer::NoAnswer,
        });
        let text = render_text(&p);
        let expected = "\
member old: offline (did not answer)
task lint: placeable on: mini, studio
task test: placeable on: studio
  mini: refuses
    - node unavailable
  late: did not answer the toolchain question in time
task app: UNPLACEABLE
  mini: refuses
    - flutter is not measured on this member (its probe gave no answer)
    - dart unavailable
    - node unavailable
  studio: refuses
    - dart unavailable
task web: UNPLACEABLE
  no member resolves it: no worker resolves node 99
2 placeable, 2 unplaceable
1 of the unplaceable tasks were not asked of every member (see the members above)
to fix on mini:
  - node unavailable
  - flutter is not measured on this member (its probe gave no answer)
  - dart unavailable
to fix on studio:
  - dart unavailable
refused whoever answers:
  - no worker resolves node 99";
        assert_eq!(text, expected);
    }

    #[test]
    fn text_names_every_unevaluated_member_state_and_omits_empty_sections() {
        let p = Placement {
            schema_version: 1,
            members: vec![
                member("a", MemberState::NotMeasured),
                member("b", MemberState::Draining),
            ],
            tasks: vec![task("t", vec![accepts("c")])],
        };
        assert_eq!(
            render_text(&p),
            "member a: not measured yet (no capability report)\n\
             member b: draining (takes no new work)\n\
             task t: placeable on: c\n\
             1 placeable, 0 unplaceable"
        );
        assert_eq!(MemberState::Measured.describe(), "measured");
    }

    #[test]
    fn json_names_the_answer_and_keeps_empty_fields_out() {
        let v = serde_json::to_value(refuses("m", &["r"], &[])).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"member":"m","answer":"refuses","reasons":["r"]})
        );
        let t = serde_json::to_value(task("t", vec![accepts("m")])).unwrap();
        assert_eq!(
            t,
            serde_json::json!({"task":"t","verdicts":[{"member":"m","answer":"accepts"}]})
        );
        let back: Placement =
            serde_json::from_value(serde_json::to_value(fixture()).unwrap()).unwrap();
        assert_eq!(back, fixture());
    }
}
