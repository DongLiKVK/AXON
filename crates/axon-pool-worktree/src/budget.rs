/// Supply one delta per call, including the planner, every provider tool turn,
/// and all retries. Use None for unknown usage; do not append an aggregate.
fn total(charges: &[Option<u64>]) -> Option<u64> {
    charges
        .iter()
        .try_fold(0_u64, |sum, &charge| sum.checked_add(charge?))
}

/// Return the full unheld balance if it can fund the next turn.
pub fn allowance(cap: u64, reserve: u64, charges: &[Option<u64>], held: u64) -> Option<u64> {
    if cap == 0 || reserve == 0 {
        return None;
    }
    let available = cap.checked_sub(total(charges)?)?.checked_sub(held)?;
    (available >= reserve).then_some(available)
}

/// A completed report must contain at least one call, all with positive usage.
pub fn accept(cap: u64, charges: &[Option<u64>]) -> bool {
    cap > 0
        && !charges.is_empty()
        && !charges.contains(&Some(0))
        && matches!(total(charges), Some(used) if used <= cap)
}

#[allow(clippy::result_large_err)]
pub(super) fn check(
    state: &super::WriterState,
    limit: Option<u64>,
    spent: u64,
    after: bool,
) -> Result<(), super::HttpWriterError> {
    use super::{PoolError, build_writer_error};

    let Some(cap) = limit else {
        return Ok(());
    };
    let message = if after {
        if accept(cap, &[Some(spent)]) {
            return Ok(());
        }
        "phase token limit exceeded"
    } else {
        if allowance(cap, cap.min(1024), &[Some(spent)], 0).is_some() {
            return Ok(());
        }
        "phase token limit reached"
    };
    Err(build_writer_error(
        state,
        PoolError::InvalidRequest(message.into()),
        "phase_token_limit",
        None,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_planner_tool_turns_and_retry_once_each() {
        let charges = [Some(3), Some(5), Some(2), Some(2)];
        assert_eq!(allowance(20, 4, &charges, 3), Some(5));
        assert_eq!(allowance(20, 5, &charges, 3), Some(5));
        assert_eq!(allowance(20, 6, &charges, 3), None);
        assert!(accept(12, &charges));
        assert!(!accept(11, &charges));
    }

    #[test]
    fn admission_and_final_reporting_have_distinct_requirements() {
        assert_eq!(allowance(10, 1, &[], 0), Some(10));
        assert_eq!(allowance(10, 1, &[Some(0)], 0), Some(10));
        assert!(!accept(10, &[]));
        assert!(!accept(10, &[Some(1), Some(0)]));
        assert!(!accept(0, &[Some(1)]));
    }

    #[test]
    fn invalid_limits_exhaustion_and_underflow_deny_admission() {
        assert_eq!(allowance(0, 1, &[], 0), None);
        assert_eq!(allowance(10, 0, &[], 0), None);
        assert_eq!(allowance(10, 1, &[Some(10)], 0), None);
        assert_eq!(allowance(10, 1, &[Some(11)], 0), None);
        assert_eq!(allowance(10, 1, &[Some(6)], 4), None);
        assert_eq!(allowance(10, 1, &[Some(6)], u64::MAX), None);
    }

    #[test]
    fn unknown_usage_and_overflow_fail_closed() {
        for charges in [[Some(1), None], [Some(u64::MAX), Some(1)]] {
            assert_eq!(allowance(u64::MAX, 1, &charges, 0), None);
            assert!(!accept(u64::MAX, &charges));
        }
        assert!(accept(u64::MAX, &[Some(u64::MAX)]));
        assert_eq!(allowance(u64::MAX, u64::MAX, &[], 0), Some(u64::MAX));
    }
}
