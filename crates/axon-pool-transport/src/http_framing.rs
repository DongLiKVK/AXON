//! Low-level bounded HTTP/1.1 framing, status-line parsing, and deadline-aware reads.

use std::io::{BufRead, ErrorKind, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use super::{MAX_HEADER_LINE_BYTES, MAX_RESPONSE_BYTES, PoolError};

pub(super) fn parse_status_code(line: &str) -> Result<u16, PoolError> {
    let mut parts = line.split_whitespace();
    let _http = parts
        .next()
        .ok_or_else(|| PoolError::InvalidResponse("empty HTTP status line".into()))?;
    parts
        .next()
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| PoolError::InvalidResponse(format!("invalid HTTP status line: {line:?}")))
}

pub(super) fn check_deadline(deadline: Instant, cancel: &AtomicBool) -> Result<(), PoolError> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    if Instant::now() >= deadline {
        return Err(PoolError::Timeout);
    }
    Ok(())
}

pub(super) fn read_line_bounded<R: BufRead>(
    reader: &mut R,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<String, PoolError> {
    read_line_bounded_with_prefill(reader, deadline, cancel, None)
}

pub(super) fn read_line_bounded_with_prefill<R: BufRead>(
    reader: &mut R,
    deadline: Instant,
    cancel: &AtomicBool,
    mut prefill: Option<&mut (
        crate::prefill_heartbeat::PrefillTracker,
        &dyn Fn(crate::prefill_heartbeat::PrefillHeartbeatSample),
    )>,
) -> Result<String, PoolError> {
    let mut out = Vec::new();
    loop {
        check_deadline(deadline, cancel)?;
        match reader.fill_buf() {
            Ok(buf) => {
                if buf.is_empty() {
                    break;
                }
                if let Some((tracker, _)) = prefill.as_deref_mut() {
                    tracker.mark_first_byte();
                }
                if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                    let take = pos + 1;
                    if out.len() + take > MAX_HEADER_LINE_BYTES {
                        return Err(PoolError::InvalidResponse(
                            "HTTP header line too large".into(),
                        ));
                    }
                    out.extend_from_slice(&buf[..take]);
                    reader.consume(take);
                    break;
                }
                let n = buf.len();
                if out.len() + n > MAX_HEADER_LINE_BYTES {
                    return Err(PoolError::InvalidResponse(
                        "HTTP header line too large".into(),
                    ));
                }
                out.extend_from_slice(buf);
                reader.consume(n);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
                    && let Some((tracker, cb)) = prefill.as_deref_mut()
                    && let Some(sample) = tracker.maybe_emit(Instant::now())
                {
                    (*cb)(sample);
                }
                continue;
            }
            Err(e) => {
                return Err(PoolError::Http {
                    status: None,
                    message: format!("read failed: {e}"),
                });
            }
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

pub(super) fn read_exact_with_deadline<R: Read>(
    reader: &mut R,
    len: usize,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Vec<u8>, PoolError> {
    let mut out = vec![0u8; len];
    let mut offset = 0usize;
    while offset < len {
        check_deadline(deadline, cancel)?;
        match reader.read(&mut out[offset..]) {
            Ok(0) => {
                return Err(PoolError::InvalidResponse(
                    "unexpected EOF before Content-Length".into(),
                ));
            }
            Ok(n) => offset += n,
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => {
                return Err(PoolError::Http {
                    status: None,
                    message: format!("body read failed: {e}"),
                });
            }
        }
    }
    Ok(out)
}

pub(super) fn read_to_eof_bounded<R: Read>(
    reader: &mut R,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Vec<u8>, PoolError> {
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        check_deadline(deadline, cancel)?;
        match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                if out.len() + n > MAX_RESPONSE_BYTES {
                    return Err(PoolError::InvalidResponse(
                        "response exceeds 8 MiB limit".into(),
                    ));
                }
                out.extend_from_slice(&chunk[..n]);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) if e.kind() == ErrorKind::UnexpectedEof && !out.is_empty() => break,
            Err(e) => {
                return Err(PoolError::Http {
                    status: None,
                    message: format!("body read failed: {e}"),
                });
            }
        }
    }
    Ok(out)
}

pub(super) fn read_chunked<R: BufRead>(
    reader: &mut R,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Vec<u8>, PoolError> {
    let mut out = Vec::new();
    loop {
        let header = read_line_bounded(reader, deadline, cancel)?;
        let size_str = header.trim().split(';').next().unwrap_or("");
        let chunk_len = usize::from_str_radix(size_str, 16)
            .map_err(|_| PoolError::InvalidResponse(format!("invalid chunk size {size_str:?}")))?;
        if chunk_len == 0 {
            let _ = read_line_bounded(reader, deadline, cancel)?;
            break;
        }
        if out.len() + chunk_len > MAX_RESPONSE_BYTES {
            return Err(PoolError::InvalidResponse(
                "chunked response exceeds 8 MiB limit".into(),
            ));
        }
        let chunk = read_exact_with_deadline(reader, chunk_len, deadline, cancel)?;
        out.extend_from_slice(&chunk);
        let crlf = read_exact_with_deadline(reader, 2, deadline, cancel)?;
        if crlf != b"\r\n" {
            return Err(PoolError::InvalidResponse(
                "invalid chunk terminator".into(),
            ));
        }
    }
    Ok(out)
}
