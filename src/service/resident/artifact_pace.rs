//! How soon the tick loop of the resident comes back after a tick that moved
//! an artifact transfer on.
//!
//! A transfer is a conversation: the parent answers an action, the step
//! polls its reply file, takes the answer and asks the next action. A fixed
//! wait of 200 ms between the ticks capped it at five chunks a second. The
//! next tick comes after a short wait instead, and while ticks find nothing
//! new the wait doubles for a few ticks, which bridges the step's turn; then
//! the loop is back at its heartbeat.
use std::time::Duration;

/// The wait after a tick that moved a transfer on.
const FIRST: Duration = Duration::from_millis(2);
/// The longest wait.
const LAST: Duration = Duration::from_millis(100);
/// How many ticks that move nothing are followed by a wait before the
/// heartbeat takes over.
const IDLE_TICKS: u32 = 7;

#[derive(Debug, Default)]
pub(super) struct ArtifactPace {
    /// Ticks since the last that moved a transfer on; `None` when the loop
    /// is at its heartbeat.
    idle: Option<u32>,
}

impl ArtifactPace {
    /// The wait before the next tick, given whether the tick that ended just
    /// now moved a transfer on; `None` for the heartbeat.
    pub(super) fn after(&mut self, progress: bool) -> Option<Duration> {
        let idle = match (progress, self.idle) {
            (true, _) => 0,
            (false, Some(n)) if n + 1 < IDLE_TICKS => n + 1,
            (false, _) => {
                self.idle = None;
                return None;
            }
        };
        self.idle = Some(idle);
        Some((FIRST * 2u32.pow(idle)).min(LAST))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Option<Duration> {
        Some(Duration::from_millis(n))
    }

    #[test]
    fn a_loop_at_its_heartbeat_stays_there_until_a_tick_moves_a_transfer() {
        let mut pace = ArtifactPace::default();
        assert_eq!(pace.after(false), None);
        assert_eq!(pace.after(false), None);
        assert_eq!(pace.after(true), ms(2));
    }

    #[test]
    fn ticks_that_move_nothing_wait_longer_and_longer_and_then_give_up() {
        let mut pace = ArtifactPace::default();
        assert_eq!(pace.after(true), ms(2));
        let idle: Vec<_> = (0..8).map(|_| pace.after(false)).collect();
        assert_eq!(
            idle,
            [ms(4), ms(8), ms(16), ms(32), ms(64), ms(100), None, None]
        );
    }

    #[test]
    fn a_tick_that_moves_a_transfer_starts_the_waits_over() {
        let mut pace = ArtifactPace::default();
        pace.after(true);
        for _ in 0..4 {
            pace.after(false);
        }
        assert_eq!(pace.after(true), ms(2));
        assert_eq!(pace.after(false), ms(4));
        // Moving on during the waits keeps the loop out of its heartbeat.
        for _ in 0..50 {
            assert_eq!(pace.after(true), ms(2));
        }
    }
}
