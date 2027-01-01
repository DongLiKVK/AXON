/// Limits sequential writer turns independently of token and loop guards.
pub struct TurnWindow {
    max: usize,
    limit: usize,
    next: Option<usize>,
    edits_at_grant: usize,
    grants: u8,
}

impl TurnWindow {
    /// Opens the initial window of at most five calls.
    pub fn new(max: usize) -> Self {
        Self {
            max,
            limit: max.min(5),
            next: Some(1),
            edits_at_grant: 0,
            grants: 0,
        }
    }

    /// Checks a one-based turn using the cumulative successful edits before it.
    /// Invalid turn numbers leave the window unchanged. A failed renewal closes it.
    pub fn admit(&mut self, turn: usize, edits: usize) -> bool {
        if self.next != Some(turn) {
            return false;
        }

        if turn > self.limit {
            if turn > self.max || self.grants >= 2 || edits <= self.edits_at_grant {
                self.next = None;
                return false;
            }
            self.limit = self.limit.saturating_add(2).min(self.max);
            self.edits_at_grant = edits;
            self.grants += 1;
        }

        self.next = turn.checked_add(1);
        true
    }
}

#[allow(clippy::result_large_err)]
pub(super) fn admit(
    window: &mut TurnWindow,
    turn: usize,
    state: &super::WriterState,
) -> Result<(), super::HttpWriterError> {
    if !window.admit(turn, state.edits_applied) {
        return Err(super::build_writer_error(
            state,
            super::PoolError::Worktree(String::from("writer stalled at progress checkpoint")),
            "writer_checkpoint_stalled",
            None,
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::TurnWindow;

    #[test]
    fn small_maxima_and_truncated_grants() {
        for max in 0..=9 {
            let mut window = TurnWindow::new(max);
            for turn in 1..=max {
                assert!(window.admit(turn, turn - 1));
            }
            assert!(!window.admit(max + 1, max));
        }
    }

    #[test]
    fn no_progress_closes_after_five_calls() {
        let mut window = TurnWindow::new(20);
        for turn in 1..=5 {
            assert!(window.admit(turn, 0));
        }
        assert!(!window.admit(6, 0));
        assert!(!window.admit(6, 1));
        assert!(!window.admit(7, 1));
    }

    #[test]
    fn same_or_lower_count_cannot_renew() {
        for edits in [2, 3] {
            let mut window = TurnWindow::new(20);
            for turn in 1..=7 {
                assert!(window.admit(turn, (turn - 1).min(3)));
            }
            assert!(!window.admit(8, edits));
        }
    }

    #[test]
    fn progress_since_each_grant_buys_only_two_extensions() {
        let mut window = TurnWindow::new(usize::MAX);
        for turn in 1..=5 {
            assert!(window.admit(turn, 0));
        }
        assert!(window.admit(6, 1));
        assert!(window.admit(7, 2));
        assert!(window.admit(8, 2));
        assert!(window.admit(9, 2));
        assert!(!window.admit(10, usize::MAX));
    }

    #[test]
    fn invalid_turns_do_not_consume_calls_or_progress() {
        let mut window = TurnWindow::new(10);
        assert!(!window.admit(0, 0));
        assert!(!window.admit(usize::MAX, usize::MAX));
        for turn in 1..=5 {
            assert!(window.admit(turn, 0));
        }
        assert!(!window.admit(5, 1));
        assert!(!window.admit(7, 1));
        assert!(window.admit(6, 1));
        assert!(!window.admit(6, 2));
        assert!(!window.admit(8, 2));
        assert!(window.admit(7, 2));
        assert!(window.admit(8, 2));
        assert!(window.admit(9, 2));
    }
}
