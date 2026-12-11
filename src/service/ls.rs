//! The text `belt ls` prints without `--json`: one aligned line per run.
//! `--json` prints the query response itself (see `cli::run_query`).

use crate::storage::query::{Page, Run, RunFacts};

/// A local time of day and date for `ms` since the UNIX epoch.
pub(crate) fn when(ms: u64) -> String {
    let Ok(seconds) = libc::time_t::try_from(ms / 1000) else {
        return "-".into();
    };
    // SAFETY: `localtime_r` writes only into the `tm` it is given.
    let tm = unsafe {
        let mut tm: libc::tm = std::mem::zeroed();
        if libc::localtime_r(&seconds, &mut tm).is_null() {
            return "-".into();
        }
        tm
    };
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        i64::from(tm.tm_year) + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec
    )
}

/// What the facts of a run say of it, in a word or two: still running, a
/// result that is still being collected, or how it ended.
pub(crate) fn standing(task_count: u64, facts: &RunFacts) -> String {
    if task_count == 0 {
        return "empty".into();
    }
    if !facts.compute_complete {
        return format!("running {}/{task_count}", facts.computed_tasks);
    }
    if facts.non_successful_tasks > 0 {
        return format!("failed ({})", facts.non_successful_tasks);
    }
    if facts.uncertain_tasks > 0 {
        return format!("uncertain ({})", facts.uncertain_tasks);
    }
    if !facts.collection_complete {
        return "collecting".into();
    }
    if facts.collection_failed_tasks + facts.required_artifact_missing_tasks > 0 {
        return "collection failed".into();
    }
    "passed".into()
}

/// Columns padded to their widest cell; the last column is not padded.
pub(crate) fn table(header: &[&str], rows: &[Vec<String>]) -> String {
    let columns = header.len();
    let mut widths: Vec<usize> = header.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate().take(columns) {
            widths[i] = widths[i].max(cell.chars().count());
        }
    }
    let line = |cells: Vec<&str>| {
        let mut out = String::new();
        for (i, cell) in cells.iter().enumerate() {
            if i + 1 == cells.len() {
                out.push_str(cell);
            } else {
                out.push_str(cell);
                out.push_str(&" ".repeat(widths[i] - cell.chars().count() + 2));
            }
        }
        out.trim_end().to_string() + "\n"
    };
    let mut out = line(header.to_vec());
    for row in rows {
        out.push_str(&line(row.iter().map(String::as_str).collect()));
    }
    out
}

/// `belt ls` as text.
pub fn render(page: &Page<Run>) -> String {
    if page.items.is_empty() {
        return "no runs\n".into();
    }
    let rows: Vec<Vec<String>> = page
        .items
        .iter()
        .map(|run| {
            vec![
                run.run_id.to_string(),
                when(run.created_at_ms),
                run.task_count.to_string(),
                standing(run.task_count, &run.facts),
            ]
        })
        .collect();
    let mut out = table(&["RUN", "CREATED", "TASKS", "STATE"], &rows);
    if let Some(cursor) = &page.next_cursor {
        out.push_str(&format!("more: belt ls --cursor {cursor}\n"));
    }
    out
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn facts(computed: u64, failed: u64, collected: u64) -> RunFacts {
        RunFacts {
            computed_tasks: computed,
            collected_tasks: collected,
            uncertain_tasks: 0,
            non_successful_tasks: failed,
            collection_failed_tasks: 0,
            required_artifact_missing_tasks: 0,
            compute_complete: computed > 0 && computed == 2,
            collection_complete: collected > 0 && collected == 2,
        }
    }

    #[test]
    fn a_run_says_where_it_stands_in_a_word() {
        assert_eq!(standing(0, &facts(0, 0, 0)), "empty");
        assert_eq!(standing(2, &facts(1, 0, 0)), "running 1/2");
        assert_eq!(standing(2, &facts(2, 1, 2)), "failed (1)");
        assert_eq!(standing(2, &facts(2, 0, 1)), "collecting");
        assert_eq!(standing(2, &facts(2, 0, 2)), "passed");
        let mut lost = facts(2, 0, 2);
        lost.collection_failed_tasks = 1;
        assert_eq!(standing(2, &lost), "collection failed");
        let mut unsure = facts(2, 0, 2);
        unsure.uncertain_tasks = 1;
        assert_eq!(standing(2, &unsure), "uncertain (1)");
    }

    #[test]
    fn the_listing_is_aligned_and_names_the_next_page() {
        let run = |n: u64| Run {
            run_id: crate::ids::RunId::generate(),
            created_at_ms: 1_700_000_000_000 + n,
            closed_at_ms: None,
            task_count: 2,
            facts: facts(2, n, 2),
            github_status: None,
        };
        let page = Page {
            items: vec![run(0), run(1)],
            next_cursor: Some("run_next".into()),
        };
        let text = render(&page);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 4, "{text}");
        assert!(lines[0].starts_with("RUN "), "{text}");
        let column = |line: &str| line.find("passed").or_else(|| line.find("failed"));
        assert_eq!(column(lines[1]), column(lines[2]), "{text}");
        assert_eq!(lines[0].find("STATE"), column(lines[1]), "{text}");
        assert!(lines[1].contains(page.items[0].run_id.as_str()));
        assert!(lines[2].ends_with("failed (1)"), "{text}");
        assert_eq!(lines[3], "more: belt ls --cursor run_next");
        assert!(serde_json::from_str::<serde_json::Value>(&text).is_err());
        let empty = Page::<Run> {
            items: vec![],
            next_cursor: None,
        };
        assert_eq!(render(&empty), "no runs\n");
    }
}
