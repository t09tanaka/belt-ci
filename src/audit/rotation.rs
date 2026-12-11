//! When and how the live file is rotated. Pure: the writer applies the plan
//! under the log's lock.

use std::path::{Path, PathBuf};

/// The file `index` of the log at `live`: the live file itself for 0,
/// `<live>.<index>` for a rotated one (1 is the newest).
pub fn file(live: &Path, index: u32) -> PathBuf {
    if index == 0 {
        return live.to_path_buf();
    }
    let mut name = live.as_os_str().to_os_string();
    name.push(format!(".{index}"));
    PathBuf::from(name)
}

/// Is the live file rotated before a line of `line_len` bytes is appended?
/// Only when it already holds something and the line would take it past
/// `max_bytes`: an empty file takes even a line longer than the bound.
pub fn must_rotate(live_len: u64, line_len: u64, max_bytes: u64) -> bool {
    live_len > 0 && live_len.saturating_add(line_len) > max_bytes
}

/// One step of a rotation, on file indexes ([`file`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Delete the file (a missing one is fine).
    Remove(u32),
    /// Rename `from` to `to` (a missing `from` is fine).
    Rename { from: u32, to: u32 },
}

/// The steps that rotate a log keeping `max_files` rotated files: the
/// oldest kept one goes, every other moves one up, the live one becomes 1.
/// With none kept, the live file is deleted.
pub fn plan(max_files: u32) -> Vec<Step> {
    if max_files == 0 {
        return vec![Step::Remove(0)];
    }
    let mut steps = vec![Step::Remove(max_files)];
    steps.extend(
        (0..max_files)
            .rev()
            .map(|from| Step::Rename { from, to: from + 1 }),
    );
    steps
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_live_and_rotated_files() {
        let live = Path::new("/s/audit.jsonl");
        assert_eq!(file(live, 0), live);
        assert_eq!(file(live, 1), Path::new("/s/audit.jsonl.1"));
        assert_eq!(file(live, 12), Path::new("/s/audit.jsonl.12"));
    }

    #[test]
    fn rotates_only_a_nonempty_file_a_line_would_overfill() {
        assert!(!must_rotate(0, 100, 10));
        assert!(!must_rotate(5, 5, 10));
        assert!(must_rotate(5, 6, 10));
        assert!(must_rotate(1, u64::MAX, 10));
        assert!(!must_rotate(1, 0, 1));
    }

    #[test]
    fn plans_the_shift() {
        assert_eq!(plan(0), vec![Step::Remove(0)]);
        assert_eq!(
            plan(1),
            vec![Step::Remove(1), Step::Rename { from: 0, to: 1 }]
        );
        assert_eq!(
            plan(3),
            vec![
                Step::Remove(3),
                Step::Rename { from: 2, to: 3 },
                Step::Rename { from: 1, to: 2 },
                Step::Rename { from: 0, to: 1 },
            ]
        );
    }
}
