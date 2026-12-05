//! The soft open-file limit (`RLIMIT_NOFILE`) the supervisor and the worker
//! raise themselves to at start, so every command they start inherits it
//! (spec chapter 15). launchd starts a LaunchAgent with a soft limit of 256,
//! too few for real test suites (a test runner that keeps a pipe per test
//! process runs out and waits for ever); hosted CI runners give 65536.

/// The soft limit commands get when the hard limit and the OS allow it.
pub const WANTED: u64 = 65536;

/// The soft limit to set, or `None` to leave it as it is. `hard` and
/// `per_process` are `None` when unlimited (or, for `per_process`, unknown:
/// Linux has no such cap besides the hard limit). The result never exceeds
/// `WANTED`, `hard` or `per_process` (macOS refuses a soft limit above
/// `kern.maxfilesperproc`), and never lowers `soft`.
pub fn target(soft: u64, hard: Option<u64>, per_process: Option<u64>) -> Option<u64> {
    let cap = [hard, per_process]
        .into_iter()
        .flatten()
        .fold(WANTED, u64::min);
    (cap > soft).then_some(cap)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn launchd_default_is_raised_to_the_wanted_limit() {
        assert_eq!(target(256, None, None), Some(WANTED));
        assert_eq!(target(256, None, Some(245_760)), Some(WANTED));
        assert_eq!(target(256, Some(1 << 20), None), Some(WANTED));
    }

    #[test]
    fn the_hard_limit_and_the_per_process_cap_bound_it() {
        assert_eq!(target(256, Some(4096), None), Some(4096));
        assert_eq!(target(256, None, Some(10_240)), Some(10_240));
        assert_eq!(target(256, Some(8192), Some(10_240)), Some(8192));
        assert_eq!(target(256, Some(10_240), Some(8192)), Some(8192));
    }

    #[test]
    fn a_limit_already_as_high_is_left_alone() {
        assert_eq!(target(WANTED, None, None), None);
        assert_eq!(target(1 << 20, None, None), None);
        assert_eq!(target(1024, Some(1024), None), None);
        assert_eq!(target(1024, None, Some(1024)), None);
        assert_eq!(target(2048, Some(1024), None), None);
        assert_eq!(target(WANTED - 1, None, None), Some(WANTED));
    }
}
