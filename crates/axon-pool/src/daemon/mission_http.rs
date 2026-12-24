use std::io::Write;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde_json::json;

use crate::scheduler::wall_now_ms;

use super::DaemonState;
use super::http_api::send_json_response_with_headers;

const SSE_POLL_INTERVAL: Duration = Duration::from_secs(5);
const LIST_LIMIT: usize = 60;
const SNAPSHOT_LIMIT: usize = 30;

pub(super) fn try_handle_mission_route(
    method: &str,
    route_path: &str,
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
) -> bool {
    match (method, route_path) {
        ("GET", "/api/missions") => {
            handle_list_missions(stream, state);
            true
        }
        ("GET", "/api/missions/events") => {
            handle_mission_events_sse(stream, state);
            true
        }
        _ => false,
    }
}

fn handle_list_missions(stream: &mut TcpStream, state: &DaemonState) {
    let body = json!({
        "ok": true,
        "missions": state.missions.list(LIST_LIMIT),
        "nowMs": wall_now_ms(),
    });
    send_json_response_with_headers(stream, 200, "OK", "Cache-Control: no-store\r\n", &body);
}

fn write_sse_frame(stream: &mut TcpStream, event_name: &str, data: &str) -> std::io::Result<()> {
    write!(stream, "event: {event_name}\ndata: {data}\n\n")?;
    stream.flush()
}

fn handle_mission_events_sse(stream: &mut TcpStream, state: &Arc<DaemonState>) {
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

    let missions = state.missions.list(SNAPSHOT_LIMIT);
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
