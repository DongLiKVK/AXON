use std::io::Write;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde_json::json;

use axon_pool_scheduler::scheduler::wall_now_ms;

use super::DaemonState;
use super::http_api::send_json_response_with_headers;

const SSE_POLL_INTERVAL: Duration = Duration::from_secs(5);
const MIN_LIMIT: usize = 1;
const LIST_LIMIT: usize = 60;
const MAX_LIST_LIMIT: usize = 200;
const SNAPSHOT_LIMIT: usize = 30;
const MAX_SNAPSHOT_LIMIT: usize = 100;

fn split_route_and_query(route_path: &str) -> (&str, Option<&str>) {
    match route_path.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (route_path, None),
    }
}

fn parse_query_param<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if k == key {
            return Some(v.trim());
        }
    }
    None
}

fn parse_clamped_limit(raw: &str, default: usize, max: usize) -> usize {
    let max = max.max(MIN_LIMIT);
    let default = default.clamp(MIN_LIMIT, max);
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return default;
    }
    if let Some(rest) = trimmed.strip_prefix('-') {
        if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()) {
            return MIN_LIMIT;
        }
        return default;
    }
    let digits = trimmed.strip_prefix('+').unwrap_or(trimmed);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return default;
    }
    match digits.parse::<usize>() {
        Ok(val) => val.clamp(MIN_LIMIT, max),
        Err(_) => max,
    }
}

fn parse_mission_limit(route_path: &str, default: usize, max: usize) -> usize {
    let max = max.max(MIN_LIMIT);
    let default = default.clamp(MIN_LIMIT, max);
    let (_, Some(query)) = split_route_and_query(route_path) else {
        return default;
    };
    let Some(raw) = parse_query_param(query, "limit") else {
        return default;
    };
    parse_clamped_limit(raw, default, max)
}

pub(super) fn try_handle_mission_route(
    method: &str,
    route_path: &str,
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
) -> bool {
    let (path, _) = split_route_and_query(route_path);
    match (method, path) {
        ("GET", "/api/missions") => {
            let limit = parse_mission_limit(route_path, LIST_LIMIT, MAX_LIST_LIMIT);
            handle_list_missions(stream, state, limit);
            true
        }
        ("GET", "/api/missions/events") => {
            let snapshot_limit =
                parse_mission_limit(route_path, SNAPSHOT_LIMIT, MAX_SNAPSHOT_LIMIT);
            handle_mission_events_sse(stream, state, snapshot_limit);
            true
        }
        _ => false,
    }
}

fn handle_list_missions(stream: &mut TcpStream, state: &DaemonState, limit: usize) {
    let body = json!({
        "ok": true,
        "missions": state.missions.list(limit),
        "nowMs": wall_now_ms(),
    });
    send_json_response_with_headers(stream, 200, "OK", "Cache-Control: no-store\r\n", &body);
}

fn write_sse_frame(stream: &mut TcpStream, event_name: &str, data: &str) -> std::io::Result<()> {
    write!(stream, "event: {event_name}\ndata: {data}\n\n")?;
    stream.flush()
}

fn handle_mission_events_sse(
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
    snapshot_limit: usize,
) {
    let headers = concat!(
        "HTTP/1.1 200 OK\r\n",
        "Content-Type: text/event-stream; charset=utf-8\r\n",
        "Cache-Control: no-store\r\n",
        "Connection: keep-alive\r\n",
        "X-Accel-Buffering: no\r\n\r\n",
    );
    if stream.write_all(headers.as_bytes()).is_err() || stream.flush().is_err() {
        return;
    }

    let missions = state.missions.list(snapshot_limit);
    let (_, mut cursor) = state.missions.events_since(u64::MAX);
    let snapshot = json!({
        "missions": missions,
        "lastSeq": cursor,
        "nowMs": wall_now_ms(),
    });
    let Ok(snap_text) = serde_json::to_string(&snapshot) else {
        return;
    };
    if write_sse_frame(stream, "snapshot", &snap_text).is_err() {
        return;
    }

    while !state.shutdown.load(Ordering::Acquire) {
        let (events, next_cursor) = state.missions.wait_for_events(cursor, SSE_POLL_INTERVAL);
        if state.shutdown.load(Ordering::Acquire) {
            break;
        }
        if events.is_empty() {
            if stream.write_all(b": keepalive\n\n").is_err() || stream.flush().is_err() {
                break;
            }
            continue;
        }
        cursor = next_cursor;
        for ev in events {
            let Ok(payload) = serde_json::to_string(&ev) else {
                continue;
            };
            if write_sse_frame(stream, "mission", &payload).is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mission_http_parse_limit_zero_negative_and_oversized_edges() {
        // Zero inputs clamp to MIN_LIMIT
        assert_eq!(
            parse_mission_limit("/api/missions?limit=0", LIST_LIMIT, MAX_LIST_LIMIT),
            MIN_LIMIT
        );
        assert_eq!(
            parse_mission_limit("/api/missions?limit=-0", LIST_LIMIT, MAX_LIST_LIMIT),
            MIN_LIMIT
        );
        assert_eq!(
            parse_mission_limit("/api/missions?limit=+0", LIST_LIMIT, MAX_LIST_LIMIT),
            MIN_LIMIT
        );
        assert_eq!(
            parse_mission_limit(
                "/api/missions/events?limit=0",
                SNAPSHOT_LIMIT,
                MAX_SNAPSHOT_LIMIT
            ),
            MIN_LIMIT
        );

        // Negative inputs (including arbitrary-width negative integers) clamp to MIN_LIMIT
        assert_eq!(
            parse_mission_limit("/api/missions?limit=-1", LIST_LIMIT, MAX_LIST_LIMIT),
            MIN_LIMIT
        );
        assert_eq!(
            parse_mission_limit("/api/missions?limit=-42", LIST_LIMIT, MAX_LIST_LIMIT),
            MIN_LIMIT
        );
        assert_eq!(
            parse_mission_limit(
                "/api/missions?limit=-999999999999999999999999999999999999",
                LIST_LIMIT,
                MAX_LIST_LIMIT
            ),
            MIN_LIMIT
        );
        assert_eq!(
            parse_mission_limit(
                "/api/missions/events?limit=-5",
                SNAPSHOT_LIMIT,
                MAX_SNAPSHOT_LIMIT
            ),
            MIN_LIMIT
        );

        // Oversized inputs (including usize/u64 overflow) clamp to max ceiling
        assert_eq!(
            parse_mission_limit("/api/missions?limit=201", LIST_LIMIT, MAX_LIST_LIMIT),
            MAX_LIST_LIMIT
        );
        assert_eq!(
            parse_mission_limit("/api/missions?limit=999999", LIST_LIMIT, MAX_LIST_LIMIT),
            MAX_LIST_LIMIT
        );
        assert_eq!(
            parse_mission_limit(
                "/api/missions?limit=18446744073709551615",
                LIST_LIMIT,
                MAX_LIST_LIMIT
            ),
            MAX_LIST_LIMIT
        );
        assert_eq!(
            parse_mission_limit(
                "/api/missions?limit=999999999999999999999999999999999999",
                LIST_LIMIT,
                MAX_LIST_LIMIT
            ),
            MAX_LIST_LIMIT
        );
        assert_eq!(
            parse_mission_limit(
                "/api/missions/events?limit=500",
                SNAPSHOT_LIMIT,
                MAX_SNAPSHOT_LIMIT
            ),
            MAX_SNAPSHOT_LIMIT
        );
    }

    #[test]
    fn mission_http_parse_limit_valid_and_malformed_queries() {
        assert_eq!(
            parse_mission_limit("/api/missions", LIST_LIMIT, MAX_LIST_LIMIT),
            LIST_LIMIT
        );
        assert_eq!(
            parse_mission_limit("/api/missions?other=1", LIST_LIMIT, MAX_LIST_LIMIT),
            LIST_LIMIT
        );
        assert_eq!(
            parse_mission_limit("/api/missions?limit=1", LIST_LIMIT, MAX_LIST_LIMIT),
            1
        );
        assert_eq!(
            parse_mission_limit(
                "/api/missions?foo=bar&limit=25&baz=1",
                LIST_LIMIT,
                MAX_LIST_LIMIT
            ),
            25
        );
        assert_eq!(
            parse_mission_limit("/api/missions?limit= 15 ", LIST_LIMIT, MAX_LIST_LIMIT),
            15
        );
        assert_eq!(
            parse_mission_limit("/api/missions?limit=+12", LIST_LIMIT, MAX_LIST_LIMIT),
            12
        );
        assert_eq!(
            parse_mission_limit("/api/missions?limit=200", LIST_LIMIT, MAX_LIST_LIMIT),
            MAX_LIST_LIMIT
        );

        // Malformed or empty inputs safely fall back to default
        for bad in [
            "/api/missions?limit=",
            "/api/missions?limit=abc",
            "/api/missions?limit=-",
            "/api/missions?limit=+",
            "/api/missions?limit=12abc",
            "/api/missions?limit=-12abc",
        ] {
            assert_eq!(
                parse_mission_limit(bad, LIST_LIMIT, MAX_LIST_LIMIT),
                LIST_LIMIT,
                "expected default for {bad}"
            );
        }
    }

    #[test]
    fn mission_http_split_route_and_query_handles_query_strings() {
        assert_eq!(
            split_route_and_query("/api/missions"),
            ("/api/missions", None)
        );
        assert_eq!(
            split_route_and_query("/api/missions?limit=10"),
            ("/api/missions", Some("limit=10"))
        );
        assert_eq!(
            split_route_and_query("/api/missions/events?limit=0&foo=bar"),
            ("/api/missions/events", Some("limit=0&foo=bar"))
        );
    }
}
