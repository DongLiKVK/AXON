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

/// Conservative non-zero token estimate from UTF-8 payload byte length.
pub fn estimate_prompt_tokens_utf8(messages_bytes: usize) -> u64 {
    (messages_bytes as u64).div_ceil(3).max(1)
}

/// Compute the effective per-turn `max_tokens` cap under an optional phase token limit.
///
/// Returns `None` when a token limit is active and zero output tokens remain, signaling the caller
/// to fail closed instead of sending an uncapped request.
pub fn effective_turn_max_tokens(
    token_limit: Option<u64>,
    spent: u64,
    estimated_input: u64,
    configured_max_tokens: Option<u32>,
) -> Option<u32> {
    let Some(cap) = token_limit else {
        return configured_max_tokens;
    };
    let available = cap.saturating_sub(spent).saturating_sub(estimated_input);
    let clamped = configured_max_tokens
        .map_or(available, |cfg| available.min(u64::from(cfg)))
        .min(u64::from(u32::MAX));
    (clamped > 0).then_some(clamped as u32)
}

fn message_bytes(messages: &[axon_pool_transport::http::ToolChatMessage]) -> usize {
    messages
        .iter()
        .map(|m| {
            let content = m.content.as_deref().map_or(0, str::len);
            let calls = m.tool_calls.as_ref().map_or(0, |tcs| {
                tcs.iter()
                    .map(|tc| tc.function.name.len().saturating_add(tc.function.arguments.len()))
                    .sum()
            });
            let id = m.tool_call_id.as_deref().map_or(0, str::len);
            m.role
                .len()
                .saturating_add(content)
                .saturating_add(calls)
                .saturating_add(id)
                .saturating_add(16)
        })
        .sum()
}

#[allow(clippy::result_large_err)]
pub(super) fn resolve_turn_max_tokens(
    state: &super::WriterState,
    phase_budget: (Option<u64>, u64),
    messages: &[axon_pool_transport::http::ToolChatMessage],
    configured_max_tokens: Option<u32>,
) -> Result<Option<u32>, super::HttpWriterError> {
    use super::{PoolError, build_writer_error};

    let (limit, spent) = phase_budget;
    check(state, limit, spent, false)?;
    let Some(cap) = limit else {
        return Ok(configured_max_tokens);
    };
    let est = estimate_prompt_tokens_utf8(message_bytes(messages));
    effective_turn_max_tokens(Some(cap), spent, est, configured_max_tokens)
        .map(Some)
        .ok_or_else(|| {
            build_writer_error(
                state,
                PoolError::InvalidRequest("phase token limit reached".into()),
                "phase_token_limit",
                None,
            )
        })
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

    #[test]
    fn effective_turn_max_tokens_clamps_and_fails_closed() {
        assert_eq!(estimate_prompt_tokens_utf8(0), 1);
        assert_eq!(estimate_prompt_tokens_utf8(300), 100);
        assert_eq!(estimate_prompt_tokens_utf8(301), 101);

        assert_eq!(effective_turn_max_tokens(None, 5_000, 1_000, None), None);
        assert_eq!(
            effective_turn_max_tokens(None, 5_000, 1_000, Some(2_048)),
            Some(2_048)
        );
        assert_eq!(
            effective_turn_max_tokens(Some(10_000), 1_100, 2_000, None),
            Some(6_900)
        );
        assert_eq!(
            effective_turn_max_tokens(Some(10_000), 1_100, 2_000, Some(4_096)),
            Some(4_096)
        );
        assert_eq!(
            effective_turn_max_tokens(Some(10_000), 8_000, 2_000, None),
            None
        );
        assert_eq!(
            effective_turn_max_tokens(Some(10_000), 9_000, 2_000, Some(4_096)),
            None
        );
        assert_eq!(
            effective_turn_max_tokens(Some(u64::MAX), 0, 1, None),
            Some(u32::MAX)
        );
    }
}
