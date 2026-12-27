//! HTTP `Retry-After` parsing, error message encoding, and dead-model classification.

use std::time::{SystemTime, UNIX_EPOCH};

/// Upper bound for any parsed `Retry-After` cooldown (1 hour).
pub const MAX_RETRY_AFTER_MS: u64 = 3_600_000;
/// Cooldown applied when an endpoint reports a dead/missing model (30 minutes).
pub const DEAD_MODEL_COOLDOWN_MS: u64 = 1_800_000;

const RETRY_AFTER_PREFIX: &str = "[retry_after_ms=";

/// Parse an HTTP `Retry-After` header value into a clamped delay in milliseconds.
///
/// Accepts either non-negative delta-seconds (integer or float) or an IMF-fixdate / RFC 2822
/// GMT/UTC HTTP-date (e.g. `"Fri, 26 Dec 2026 05:10:00 GMT"`).
pub fn parse_retry_after_ms(raw: &str, now_ms: u64) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<f64>() {
        return if secs.is_finite() && secs >= 0.0 {
            Some(((secs * 1000.0).ceil() as u64).min(MAX_RETRY_AFTER_MS))
        } else {
            None
        };
    }
    let target_ms = parse_http_date_ms(trimmed)?;
    Some(target_ms.saturating_sub(now_ms).min(MAX_RETRY_AFTER_MS))
}

fn parse_http_date_ms(s: &str) -> Option<u64> {
    let tokens: Vec<&str> = s.split_whitespace().collect();
    let (day_s, mon_s, year_s, time_s, tz_s) = match tokens.as_slice() {
        [_dow, d, m, y, t, tz] => (*d, *m, *y, *t, *tz),
        [d, m, y, t, tz] => (*d, *m, *y, *t, *tz),
        _ => return None,
    };
    if !tz_s.eq_ignore_ascii_case("GMT") && !tz_s.eq_ignore_ascii_case("UTC") {
        return None;
    }
    let day: u32 = day_s.parse().ok()?;
    let month: u32 = parse_month(mon_s)?;
    let year: i64 = year_s.parse().ok()?;
    if !(1970..=9999).contains(&year) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    let mut parts = time_s.split(':');
    let hour: u64 = parts.next()?.parse().ok()?;
    let min: u64 = parts.next()?.parse().ok()?;
    let sec: u64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if days < 0 {
        return None;
    }
    let total_secs = (days as u64)
        .checked_mul(86_400)?
        .checked_add(hour * 3_600 + min * 60 + sec)?;
    total_secs.checked_mul(1_000)
}

fn parse_month(mon: &str) -> Option<u32> {
    const MONTHS: [&str; 12] = [
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ];
    MONTHS
        .iter()
        .position(|&m| mon.eq_ignore_ascii_case(m))
        .map(|idx| (idx + 1) as u32)
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's civil-to-days algorithm returning days since 1970-01-01.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m_adj = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * m_adj + 2) / 5 + (d as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

/// Prefix an HTTP error excerpt with `[retry_after_ms=<ms>] ` when `retry_after_ms` is present.
pub fn format_http_error_with_retry_after(excerpt: &str, retry_after_ms: Option<u64>) -> String {
    match retry_after_ms {
        Some(ms) => format!("{RETRY_AFTER_PREFIX}{ms}] {excerpt}"),
        None => excerpt.to_string(),
    }
}

/// Extract a clamped `Retry-After` millisecond hint embedded in a [`crate::PoolError::Http`] message.
pub fn extract_retry_after_ms(err: &crate::PoolError) -> Option<u64> {
    let crate::PoolError::Http { message, .. } = err else {
        return None;
    };
    let rest = message.strip_prefix(RETRY_AFTER_PREFIX)?;
    let end = rest.find(']')?;
    let ms: u64 = rest[..end].parse().ok()?;
    Some(ms.min(MAX_RETRY_AFTER_MS))
}

/// Return `true` when an HTTP error indicates the configured model is missing or unsupported.
pub fn is_dead_model_http_error(status: Option<u16>, message: &str) -> bool {
    if status == Some(404) {
        return true;
    }
    if status == Some(400) {
        let lower = message.to_ascii_lowercase();
        return [
            "model_not_found",
            "model not found",
            "does not exist",
            "unknown model",
            "model is not supported",
            "not_found_error",
        ]
        .iter()
        .any(|pat| lower.contains(pat));
    }
    false
}

/// Current wall-clock time in Unix milliseconds.
pub fn wall_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PoolError;

    #[test]
    fn parses_numeric_seconds_including_zero_and_rejects_negative() {
        assert_eq!(parse_retry_after_ms("", 1_000), None);
        assert_eq!(parse_retry_after_ms("   ", 1_000), None);
        assert_eq!(parse_retry_after_ms("0", 1_000), Some(0));
        assert_eq!(parse_retry_after_ms("0.0", 1_000), Some(0));
        assert_eq!(parse_retry_after_ms("12", 1_000), Some(12_000));
        assert_eq!(parse_retry_after_ms("1.25", 1_000), Some(1_250));
        assert_eq!(
            parse_retry_after_ms("999999", 1_000),
            Some(MAX_RETRY_AFTER_MS)
        );
        assert_eq!(parse_retry_after_ms("-5", 1_000), None);
        assert_eq!(parse_retry_after_ms("-0.1", 1_000), None);
        assert_eq!(parse_retry_after_ms("NaN", 1_000), None);
        assert_eq!(parse_retry_after_ms("inf", 1_000), None);
    }

    #[test]
    fn parses_imf_fixdate_and_clamps_past_and_far_future() {
        // 1970-01-01 00:01:00 GMT == 60_000 ms
        assert_eq!(
            parse_retry_after_ms("Thu, 01 Jan 1970 00:01:00 GMT", 15_000),
            Some(45_000)
        );
        // Past date clamps to 0
        assert_eq!(
            parse_retry_after_ms("Thu, 01 Jan 1970 00:01:00 GMT", 90_000),
            Some(0)
        );
        // Far future clamps to MAX_RETRY_AFTER_MS
        assert_eq!(
            parse_retry_after_ms("Fri, 26 Dec 2026 05:10:00 GMT", 0),
            Some(MAX_RETRY_AFTER_MS)
        );
        assert_eq!(parse_retry_after_ms("not a date", 0), None);
        assert_eq!(
            parse_retry_after_ms("Thu, 31 Feb 2026 00:00:00 GMT", 0),
            None
        );
    }

    #[test]
    fn formats_and_extracts_retry_after_prefix() {
        let msg = format_http_error_with_retry_after("rate limited", Some(25_000));
        assert_eq!(msg, "[retry_after_ms=25000] rate limited");
        let err = PoolError::Http {
            status: Some(429),
            message: msg,
        };
        assert_eq!(extract_retry_after_ms(&err), Some(25_000));

        let plain = format_http_error_with_retry_after("rate limited", None);
        assert_eq!(plain, "rate limited");
        assert_eq!(extract_retry_after_ms(&PoolError::Timeout), None);
    }

    #[test]
    fn classifies_dead_model_http_errors() {
        assert!(is_dead_model_http_error(Some(404), "anything"));
        assert!(is_dead_model_http_error(
            Some(400),
            "Error: Model_Not_Found in registry"
        ));
        assert!(is_dead_model_http_error(
            Some(400),
            "The model `foo` does not exist"
        ));
        assert!(!is_dead_model_http_error(Some(400), "invalid max_tokens"));
        assert!(!is_dead_model_http_error(Some(429), "model not found"));
    }
}
