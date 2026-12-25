#[allow(dead_code)]
mod backup;
mod hosts;
#[allow(dead_code)]
mod patch;

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use axon_cli::hook_cmd::HookMode;

const PAGE_HTML: &str = include_str!("setup/page.html");

const SESSION_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_POLL_INTERVAL: Duration = Duration::from_millis(25);
const MAX_HEADER_BYTES: usize = 8 * 1024;
const MAX_HEADERS: usize = 64;
const MAX_BODY_BYTES: usize = 1024;

const CSP_HEADER: &str = "default-src 'none'; style-src 'unsafe-inline'; script-src 'none'; connect-src 'none'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'";

#[derive(Debug, clap::Args)]
pub(super) struct Options {
    /// Roll back host config changes using a verified pre-write snapshot instead of starting the browser setup page.
    #[arg(long)]
    pub rollback: bool,
    /// Filter snapshot rollback to a single host (codex, claude, dsh, antigravity).
    #[arg(long)]
    pub host: Option<String>,
    /// Specific snapshot ID to roll back (defaults to latest matching snapshot).
    #[arg(long)]
    pub snapshot: Option<String>,
    /// Emit machine-readable JSON for --rollback.
    #[arg(long)]
    pub json: bool,
}

impl Options {
    pub(super) fn run(self) -> Result<(), String> {
        if self.rollback {
            let report = backup::rollback_snapshot(self.host.as_deref(), self.snapshot.as_deref())?;
            if self.json {
                let body = serde_json::to_string_pretty(&report)
                    .map_err(|err| format!("failed to serialize rollback report: {err}"))?;
                println!("{body}");
            } else {
                println!(
                    "rolled back snapshot {} (host={}): restored={} removed={}",
                    report.snapshot_id,
                    report.host,
                    report.restored_files.len(),
                    report.removed_files.len()
                );
            }
            return Ok(());
        }
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .map_err(|err| format!("failed to bind local setup server on 127.0.0.1:0: {err}"))?;
        let local_addr = listener
            .local_addr()
            .map_err(|err| format!("failed to inspect local setup server address: {err}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|err| format!("failed to configure setup listener timeout mode: {err}"))?;

        let port = local_addr.port();
        let token = uuid::Uuid::new_v4().to_string();
        let expected_host = format!("127.0.0.1:{port}");
        let expected_origin = format!("http://{expected_host}");
        let expected_path = format!("/{token}");
        let setup_url = format!("{expected_origin}{expected_path}");

        {
            let mut stdout = io::stdout().lock();
            writeln!(stdout, "{setup_url}")
                .map_err(|err| format!("failed to write setup URL to stdout: {err}"))?;
            stdout
                .flush()
                .map_err(|err| format!("failed to flush setup URL to stdout: {err}"))?;
        }

        let session = SessionConfig {
            expected_host,
            expected_origin,
            expected_path,
            deadline: Instant::now() + SESSION_TIMEOUT,
        };
        let mut consumed = false;

        loop {
            if Instant::now() >= session.deadline {
                return Err("授权会话已超时（10 分钟），未修改任何配置。".to_string());
            }

            match listener.accept() {
                Ok((stream, _peer)) => {
                    if let Some(outcome) = handle_connection(stream, &session, &mut consumed) {
                        return outcome;
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    let remaining = session.deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err("授权会话已超时（10 分钟），未修改任何配置。".to_string());
                    }
                    thread::sleep(remaining.min(ACCEPT_POLL_INTERVAL));
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    return Err(format!("setup server accept failed: {err}"));
                }
            }
        }
    }
}

struct SessionConfig {
    expected_host: String,
    expected_origin: String,
    expected_path: String,
    deadline: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Method {
    Get,
    Post,
}

#[derive(Debug)]
struct HttpRequest {
    method: Method,
    target: String,
    host: Option<String>,
    origin: Option<String>,
    sec_fetch_site: Option<String>,
    content_type: Option<String>,
    body: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Enable,
    Disable,
    Cancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FormSubmission {
    action: Action,
    host: Option<&'static str>,
    enable_hook: bool,
    hook_mode: HookMode,
}

#[derive(Debug)]
struct HttpError {
    status: u16,
    reason: &'static str,
    message: String,
    allow_header: Option<&'static str>,
}

impl HttpError {
    fn new(status: u16, reason: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            reason,
            message: message.into(),
            allow_header: None,
        }
    }

    fn method_not_allowed() -> Self {
        Self {
            status: 405,
            reason: "Method Not Allowed",
            message: "仅允许使用 GET 或 POST 访问本机授权页面。".to_string(),
            allow_header: Some("GET, POST"),
        }
    }
}

fn handle_connection(
    mut stream: TcpStream,
    session: &SessionConfig,
    consumed: &mut bool,
) -> Option<Result<(), String>> {
    if stream.set_nonblocking(false).is_err() {
        return None;
    }

    let request_deadline = (Instant::now() + REQUEST_TIMEOUT).min(session.deadline);
    let request = match read_http_request(&mut stream, request_deadline) {
        Ok(req) => req,
        Err(http_err) => {
            let body = render_error_page("请求无效", &http_err.message);
            let _ = write_http_response(
                &mut stream,
                http_err.status,
                http_err.reason,
                &body,
                http_err.allow_header,
                request_deadline,
            );
            return None;
        }
    };

    if request.host.as_deref() != Some(session.expected_host.as_str()) {
        let body = render_error_page("拒绝访问", "Host 请求头与本机一次性服务地址不匹配。");
        let _ = write_http_response(&mut stream, 403, "Forbidden", &body, None, request_deadline);
        return None;
    }

    if !constant_time_eq(request.target.as_bytes(), session.expected_path.as_bytes()) {
        let body = render_error_page("页面不存在", "请通过终端输出的完整一次性授权链接访问。");
        let _ = write_http_response(&mut stream, 404, "Not Found", &body, None, request_deadline);
        return None;
    }

    if *consumed {
        let body = render_error_page(
            "链接已失效",
            "该一次性授权链接已被使用，请重新运行 axon setup。",
        );
        let _ = write_http_response(&mut stream, 410, "Gone", &body, None, request_deadline);
        return None;
    }

    match request.method {
        Method::Get => {
            let _ = write_http_response(&mut stream, 200, "OK", PAGE_HTML, None, request_deadline);
            None
        }
        Method::Post => {
            if request.origin.as_deref() != Some(session.expected_origin.as_str()) {
                let body = render_error_page(
                    "拒绝跨源提交",
                    "POST 请求必须来自本机授权页面同源地址（Origin 校验失败）。",
                );
                let _ = write_http_response(
                    &mut stream,
                    403,
                    "Forbidden",
                    &body,
                    None,
                    request_deadline,
                );
                return None;
            }

            if request
                .sec_fetch_site
                .as_deref()
                .is_some_and(|fetch_site| !fetch_site.eq_ignore_ascii_case("same-origin"))
            {
                let body = render_error_page(
                    "拒绝跨源提交",
                    "检测到非同源提交请求（Sec-Fetch-Site 校验失败）。",
                );
                let _ = write_http_response(
                    &mut stream,
                    403,
                    "Forbidden",
                    &body,
                    None,
                    request_deadline,
                );
                return None;
            }

            if !request
                .content_type
                .as_deref()
                .is_some_and(is_valid_form_content_type)
            {
                let body = render_error_page(
                    "不支持的提交格式",
                    "表单提交仅支持 application/x-www-form-urlencoded。",
                );
                let _ = write_http_response(
                    &mut stream,
                    415,
                    "Unsupported Media Type",
                    &body,
                    None,
                    request_deadline,
                );
                return None;
            }

            let submission = match parse_form_submission(&request.body) {
                Ok(parsed) => parsed,
                Err(msg) => {
                    let body = render_error_page("表单参数无效", &msg);
                    let _ = write_http_response(
                        &mut stream,
                        400,
                        "Bad Request",
                        &body,
                        None,
                        request_deadline,
                    );
                    return None;
                }
            };

            *consumed = true;

            match submission.action {
                Action::Cancel => {
                    let body = render_cancel_page();
                    let _ =
                        write_http_response(&mut stream, 200, "OK", &body, None, request_deadline);
                    Some(Ok(()))
                }
                Action::Enable | Action::Disable => {
                    let host = submission
                        .host
                        .expect("host validated for enable/disable action");
                    let enable = matches!(submission.action, Action::Enable);
                    let hook_opt = if enable && submission.enable_hook {
                        Some(submission.hook_mode)
                    } else {
                        None
                    };
                    match hosts::apply(host, enable, hook_opt) {
                        Ok(()) => {
                            let body = render_result_page(host, enable, hook_opt);
                            let _ = write_http_response(
                                &mut stream,
                                200,
                                "OK",
                                &body,
                                None,
                                request_deadline,
                            );
                            Some(Ok(()))
                        }
                        Err(err) => {
                            let body = render_apply_error_page(host, enable, &err);
                            let _ = write_http_response(
                                &mut stream,
                                409,
                                "Conflict",
                                &body,
                                None,
                                request_deadline,
                            );
                            Some(Err(err))
                        }
                    }
                }
            }
        }
    }
}

fn read_http_request(stream: &mut TcpStream, deadline: Instant) -> Result<HttpRequest, HttpError> {
    let mut raw = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    let header_end = loop {
        if let Some(pos) = find_header_end(&raw) {
            break pos;
        }
        if raw.len() >= MAX_HEADER_BYTES {
            return Err(HttpError::new(
                431,
                "Request Header Fields Too Large",
                "HTTP 请求头超出长度限制。",
            ));
        }

        let remaining = remaining_timeout(deadline)?;
        stream
            .set_read_timeout(Some(remaining))
            .map_err(|_| HttpError::new(500, "Internal Server Error", "无法设置连接超时。"))?;

        let max_read = (MAX_HEADER_BYTES - raw.len()).min(chunk.len());
        match stream.read(&mut chunk[..max_read]) {
            Ok(0) => {
                return Err(HttpError::new(
                    400,
                    "Bad Request",
                    "连接在完整 HTTP 请求到达前关闭。",
                ));
            }
            Ok(n) => raw.extend_from_slice(&chunk[..n]),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err)
                if err.kind() == io::ErrorKind::WouldBlock
                    || err.kind() == io::ErrorKind::TimedOut =>
            {
                return Err(HttpError::new(
                    408,
                    "Request Timeout",
                    "读取 HTTP 请求超时。",
                ));
            }
            Err(_) => {
                return Err(HttpError::new(400, "Bad Request", "读取 HTTP 请求失败。"));
            }
        }
    };

    let header_bytes = &raw[..header_end];
    let body_prefix = &raw[header_end + 4..];

    let header_str = std::str::from_utf8(header_bytes)
        .map_err(|_| HttpError::new(400, "Bad Request", "HTTP 请求头包含无效 UTF-8 字节。"))?;

    let mut lines = header_str.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| HttpError::new(400, "Bad Request", "缺少 HTTP 请求行。"))?;

    let mut parts = request_line.split(' ');
    let method_str = parts
        .next()
        .ok_or_else(|| HttpError::new(400, "Bad Request", "HTTP 请求行格式错误。"))?;
    let target = parts
        .next()
        .ok_or_else(|| HttpError::new(400, "Bad Request", "HTTP 请求行缺少路径。"))?;
    let version = parts
        .next()
        .ok_or_else(|| HttpError::new(400, "Bad Request", "HTTP 请求行缺少协议版本。"))?;
    if parts.next().is_some() || target.is_empty() {
        return Err(HttpError::new(
            400,
            "Bad Request",
            "HTTP 请求行包含多余字段。",
        ));
    }
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(HttpError::new(
            505,
            "HTTP Version Not Supported",
            "不支持的 HTTP 协议版本。",
        ));
    }

    let method = match method_str {
        "GET" => Method::Get,
        "POST" => Method::Post,
        _ => return Err(HttpError::method_not_allowed()),
    };

    let mut host: Option<String> = None;
    let mut origin: Option<String> = None;
    let mut sec_fetch_site: Option<String> = None;
    let mut content_type: Option<String> = None;
    let mut content_length: Option<usize> = None;
    let mut header_count = 0usize;

    for line in lines {
        header_count += 1;
        if header_count > MAX_HEADERS {
            return Err(HttpError::new(
                431,
                "Request Header Fields Too Large",
                "HTTP 请求头数量超出限制。",
            ));
        }
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| HttpError::new(400, "Bad Request", "HTTP 请求头格式无效。"))?;
        if name.is_empty() || name.bytes().any(|b| b.is_ascii_whitespace()) {
            return Err(HttpError::new(400, "Bad Request", "HTTP 请求头名称无效。"));
        }
        let value = value.trim();

        if name.eq_ignore_ascii_case("host") {
            if host.is_some() {
                return Err(HttpError::new(
                    400,
                    "Bad Request",
                    "不允许重复的 Host 请求头。",
                ));
            }
            host = Some(value.to_string());
        } else if name.eq_ignore_ascii_case("origin") {
            if origin.is_some() {
                return Err(HttpError::new(
                    400,
                    "Bad Request",
                    "不允许重复的 Origin 请求头。",
                ));
            }
            origin = Some(value.to_string());
        } else if name.eq_ignore_ascii_case("sec-fetch-site") {
            if sec_fetch_site.is_some() {
                return Err(HttpError::new(
                    400,
                    "Bad Request",
                    "不允许重复的 Sec-Fetch-Site 请求头。",
                ));
            }
            sec_fetch_site = Some(value.to_string());
        } else if name.eq_ignore_ascii_case("content-type") {
            if content_type.is_some() {
                return Err(HttpError::new(
                    400,
                    "Bad Request",
                    "不允许重复的 Content-Type 请求头。",
                ));
            }
            content_type = Some(value.to_string());
        } else if name.eq_ignore_ascii_case("content-length") {
            if content_length.is_some() {
                return Err(HttpError::new(
                    400,
                    "Bad Request",
                    "不允许重复的 Content-Length 请求头。",
                ));
            }
            if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(HttpError::new(
                    400,
                    "Bad Request",
                    "Content-Length 请求头无效。",
                ));
            }
            let parsed = value.parse::<usize>().map_err(|_| {
                HttpError::new(413, "Payload Too Large", "请求体长度超出允许上限。")
            })?;
            content_length = Some(parsed);
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            return Err(HttpError::new(
                400,
                "Bad Request",
                "不支持 Transfer-Encoding 分块请求。",
            ));
        }
    }

    let body = match method {
        Method::Get => {
            if content_length.unwrap_or(0) > 0 || !body_prefix.is_empty() {
                return Err(HttpError::new(
                    400,
                    "Bad Request",
                    "GET 请求不允许携带请求体。",
                ));
            }
            Vec::new()
        }
        Method::Post => {
            let expected_len = content_length.ok_or_else(|| {
                HttpError::new(411, "Length Required", "POST 请求缺少 Content-Length。")
            })?;
            if expected_len > MAX_BODY_BYTES {
                return Err(HttpError::new(
                    413,
                    "Payload Too Large",
                    "表单请求体超出长度限制。",
                ));
            }
            if body_prefix.len() > expected_len {
                return Err(HttpError::new(
                    400,
                    "Bad Request",
                    "请求体包含超出 Content-Length 的多余数据。",
                ));
            }

            let mut body = Vec::with_capacity(expected_len);
            body.extend_from_slice(body_prefix);

            while body.len() < expected_len {
                let remaining = remaining_timeout(deadline)?;
                stream.set_read_timeout(Some(remaining)).map_err(|_| {
                    HttpError::new(500, "Internal Server Error", "无法设置读取超时。")
                })?;

                let need = (expected_len - body.len()).min(chunk.len());
                match stream.read(&mut chunk[..need]) {
                    Ok(0) => {
                        return Err(HttpError::new(
                            400,
                            "Bad Request",
                            "请求体未传输完整即断开连接。",
                        ));
                    }
                    Ok(n) => body.extend_from_slice(&chunk[..n]),
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err)
                        if err.kind() == io::ErrorKind::WouldBlock
                            || err.kind() == io::ErrorKind::TimedOut =>
                    {
                        return Err(HttpError::new(
                            408,
                            "Request Timeout",
                            "读取表单请求体超时。",
                        ));
                    }
                    Err(_) => {
                        return Err(HttpError::new(400, "Bad Request", "读取表单请求体失败。"));
                    }
                }
            }
            body
        }
    };

    Ok(HttpRequest {
        method,
        target: target.to_string(),
        host,
        origin,
        sec_fetch_site,
        content_type,
        body,
    })
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|window| window == b"\r\n\r\n")
}

fn remaining_timeout(deadline: Instant) -> Result<Duration, HttpError> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(HttpError::new(
            408,
            "Request Timeout",
            "HTTP 请求处理超时。",
        ));
    }
    Ok(remaining)
}

fn is_valid_form_content_type(header_value: &str) -> bool {
    let mut parts = header_value.split(';');
    let Some(media_type) = parts.next() else {
        return false;
    };
    if !media_type
        .trim()
        .eq_ignore_ascii_case("application/x-www-form-urlencoded")
    {
        return false;
    }
    for param in parts {
        let param = param.trim();
        if param.is_empty() {
            continue;
        }
        let Some((key, val)) = param.split_once('=') else {
            return false;
        };
        if !key.trim().eq_ignore_ascii_case("charset") {
            return false;
        }
        let val = val.trim().trim_matches('"');
        if !val.eq_ignore_ascii_case("utf-8") {
            return false;
        }
    }
    true
}

fn parse_form_submission(body: &[u8]) -> Result<FormSubmission, String> {
    if body.is_empty() {
        return Err("表单内容为空。".to_string());
    }
    let body_str = std::str::from_utf8(body).map_err(|_| "表单内容包含无效 UTF-8。".to_string())?;

    let mut action: Option<Action> = None;
    let mut host: Option<&'static str> = None;
    let mut saw_host_field = false;
    let mut enable_hook = false;
    let mut saw_enable_hook = false;
    let mut hook_mode = HookMode::FillPool;
    let mut saw_hook_mode = false;

    for pair in body_str.split('&') {
        if pair.is_empty() {
            return Err("表单包含空字段。".to_string());
        }
        let (raw_key, raw_val) = pair
            .split_once('=')
            .ok_or_else(|| "表单字段格式无效。".to_string())?;
        let key = percent_decode(raw_key)?;
        let val = percent_decode(raw_val)?;

        match key.as_str() {
            "action" => {
                if action.is_some() {
                    return Err("不允许重复提交 action 字段。".to_string());
                }
                action = Some(match val.as_str() {
                    "enable" => Action::Enable,
                    "disable" => Action::Disable,
                    "cancel" => Action::Cancel,
                    _ => {
                        return Err(
                            "无效的操作类型（仅允许 enable、disable 或 cancel）。".to_string()
                        );
                    }
                });
            }
            "host" => {
                if saw_host_field {
                    return Err("不允许重复提交 host 字段，一次仅支持处理一个宿主。".to_string());
                }
                saw_host_field = true;
                if !val.is_empty() {
                    host = Some(parse_host_value(&val)?);
                }
            }
            "enable_hook" => {
                if saw_enable_hook {
                    return Err("不允许重复提交 enable_hook 字段。".to_string());
                }
                saw_enable_hook = true;
                enable_hook = match val.as_str() {
                    "1" | "true" | "on" => true,
                    _ => return Err("无效的 enable_hook 字段值。".to_string()),
                };
            }
            "hook_mode" => {
                if saw_hook_mode {
                    return Err("不允许重复提交 hook_mode 字段。".to_string());
                }
                saw_hook_mode = true;
                hook_mode = match val.as_str() {
                    "fill-pool" => HookMode::FillPool,
                    "strict" => HookMode::Strict,
                    _ => {
                        return Err("无效的硬钩子模式（仅允许 fill-pool 或 strict）。".to_string());
                    }
                };
            }
            _ => {
                return Err("包含未允许的表单字段。".to_string());
            }
        }
    }

    let action = action.ok_or_else(|| "缺少必需的 action 字段。".to_string())?;
    match action {
        Action::Cancel => Ok(FormSubmission {
            action,
            host,
            enable_hook,
            hook_mode,
        }),
        Action::Enable | Action::Disable => {
            if host.is_none() {
                return Err(
                    "请先选择一个宿主（Codex、DSH、Antigravity 或 Claude Code）再执行启用或撤销。"
                        .to_string(),
                );
            }
            Ok(FormSubmission {
                action,
                host,
                enable_hook,
                hook_mode,
            })
        }
    }
}

fn parse_host_value(value: &str) -> Result<&'static str, String> {
    match value {
        "codex" => Ok("codex"),
        "dsh" => Ok("dsh"),
        "antigravity" => Ok("antigravity"),
        "claude" => Ok("claude"),
        _ => Err("无效的宿主标识（仅允许 codex、dsh、antigravity 或 claude）。".to_string()),
    }
}

fn percent_decode(input: &str) -> Result<String, String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        match bytes[idx] {
            b'+' => {
                out.push(b' ');
                idx += 1;
            }
            b'%' => {
                if idx + 2 >= bytes.len() {
                    return Err("表单百分号编码不完整。".to_string());
                }
                let hi = decode_hex(bytes[idx + 1])?;
                let lo = decode_hex(bytes[idx + 2])?;
                out.push((hi << 4) | lo);
                idx += 3;
            }
            b => {
                out.push(b);
                idx += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| "表单字段包含无效 UTF-8 编码。".to_string())
}

fn decode_hex(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err("表单百分号编码无效。".to_string()),
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn write_http_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    body: &str,
    allow_header: Option<&str>,
    deadline: Instant,
) -> io::Result<()> {
    let remaining = deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(200));
    stream.set_write_timeout(Some(remaining))?;

    let body_bytes = body.as_bytes();
    let mut response = String::with_capacity(body_bytes.len() + 512);
    response.push_str(&format!("HTTP/1.1 {status} {reason}\r\n"));
    response.push_str("Content-Type: text/html; charset=utf-8\r\n");
    response.push_str(&format!("Content-Length: {}\r\n", body_bytes.len()));
    response.push_str(&format!("Content-Security-Policy: {CSP_HEADER}\r\n"));
    response.push_str("Cache-Control: no-store\r\n");
    response.push_str("Pragma: no-cache\r\n");
    response.push_str("X-Frame-Options: DENY\r\n");
    response.push_str("X-Content-Type-Options: nosniff\r\n");
    response.push_str("Referrer-Policy: same-origin\r\n");
    if let Some(allow) = allow_header {
        response.push_str(&format!("Allow: {allow}\r\n"));
    }
    response.push_str("Connection: close\r\n\r\n");
    response.push_str(body);

    stream.write_all(response.as_bytes())?;
    stream.flush()?;
    let _ = stream.shutdown(Shutdown::Write);
    Ok(())
}

fn host_display_name(host: &str) -> &'static str {
    match host {
        "codex" => "Codex",
        "dsh" => "DSH",
        "antigravity" => "Antigravity",
        "claude" => "Claude Code",
        _ => "未知宿主",
    }
}

fn render_result_page(host: &str, enable: bool, hook_mode: Option<HookMode>) -> String {
    let host_name = host_display_name(host);
    let (title, badge, summary, next_step) = if enable {
        let reload_hint = match (host, hook_mode) {
            ("antigravity", Some(_)) => {
                "请前往 Antigravity 的插件/规则设置中手动启用独立插件 <code>axon-controller</code>，使其规则与原生硬钩子生效（未修改共享 <code>GEMINI.md</code> 与 <code>axon-rs</code>）。"
            }
            ("antigravity", None) => {
                "请前往 Antigravity 的插件/规则设置中手动启用独立插件 <code>axon-controller</code>，使其规则生效（本操作未修改共享 <code>GEMINI.md</code>）。"
            }
            ("dsh", Some(_)) => {
                "请重新加载宿主使规则生效；DSH 薄插件桥接模板已生成于 <code>plugins/axon-hook-bridge/</code>，可按其中 <code>README.md</code> 挂载。"
            }
            ("codex", Some(_)) => {
                "请重新加载 Codex 或开启新会话；若原存在 <code>gate.cjs</code> 钩子配置，已备份至 <code>hooks.json.bak</code>，撤销时会自动恢复。"
            }
            ("claude", Some(_)) => {
                "请重新加载 Claude Code 或开启新会话，使 <code>CLAUDE.md</code> 与增量合并的 <code>settings.json</code> 钩子生效。"
            }
            _ => "请重新加载当前宿主或开启新会话，使写入的主控分工规则生效。",
        };
        let summary = match hook_mode {
            Some(mode) => format!(
                "已按您的自愿授权为 {host_name} 写入受管 Axon 主控分工规则块，并启用原生硬钩子（模式：<code>{}</code>），未改动其他无关内容。",
                mode.as_str()
            ),
            None => format!(
                "已按您的自愿授权为 {host_name} 写入受管 Axon 主控分工规则块（未启用硬钩子），未改动其他无关内容。"
            ),
        };
        (
            format!("已为 {host_name} 启用 Axon 主控模式"),
            "启用完成",
            summary,
            reload_hint,
        )
    } else {
        (
            format!("已撤销 {host_name} 的 Axon 主控模式"),
            "撤销完成",
            format!(
                "已安全移除 {host_name} 中的 Axon 受管主控规则块及受管硬钩子条目（若存在 Codex <code>hooks.json.bak</code> 已恢复），并保留您的其他自定义编辑。"
            ),
            "请重新加载当前宿主或开启新会话，使变更生效。",
        )
    };

    render_status_layout(
        &title, badge, "#14532d", "#dcfce7", &summary, next_step, true,
    )
}

fn render_cancel_page() -> String {
    render_status_layout(
        "已暂不启用 Axon 主控模式",
        "已取消",
        "#334155",
        "#e2e8f0",
        "本次授权已取消，未向磁盘写入或修改任何宿主配置。",
        "您可以直接关闭此浏览器标签页；如需稍后配置，请重新运行 <code>axon setup</code>。",
        true,
    )
}

fn render_apply_error_page(host: &str, enable: bool, err: &str) -> String {
    let host_name = host_display_name(host);
    let action_text = if enable { "启用" } else { "撤销" };
    let title = format!("未能{action_text} {host_name} 的 Axon 主控模式");
    let escaped = html_escape(err);
    let summary = format!(
        "出于安全保护，系统已拒绝覆盖可能被修改、损坏、非 UTF-8 或符号链接的目标文件。详细原因：<code>{escaped}</code>"
    );
    render_status_layout(
        &title,
        "已中止",
        "#991b1b",
        "#fee2e2",
        &summary,
        "请检查对应宿主规则文件后，重新运行 <code>axon setup</code> 重试。",
        true,
    )
}

fn render_error_page(title: &str, message: &str) -> String {
    let escaped = html_escape(message);
    render_status_layout(
        title,
        "请求未完成",
        "#991b1b",
        "#fee2e2",
        &escaped,
        "未对磁盘配置做出任何修改。",
        false,
    )
}

fn render_status_layout(
    title: &str,
    badge: &str,
    badge_fg: &str,
    badge_bg: &str,
    summary_html: &str,
    next_step_html: &str,
    show_mcp_section: bool,
) -> String {
    let mcp_section = if show_mcp_section {
        r#"<section class="box">
  <h2>MCP 接入与模型池说明</h2>
  <p><strong>当前未自动连接 MCP：</strong>本次页面仅处理主控分工规则的自愿授权，不会代您信任工作区、变更权限、启动模型、修改已有 MCP 配置或选择外发池。</p>
  <p>若目标宿主尚未接入 Axon MCP，可在可信工作区中参考以下命令获取接入配置：</p>
  <pre>axon mcp --workspace . --config</pre>
  <p>模型池与外发路由需在 Axon 配置中独立设置；在您完成 MCP 接入与模型池配置前，Axon 不会假定已连接或静默外发。</p>
</section>
<p class="foot">本一次性授权服务已结束并失效，您现在可以关闭此页面。</p>"#
    } else {
        r#"<p class="foot">请返回终端确认一次性授权链接，或重新运行 <code>axon setup</code>。</p>"#
    };

    format!(
        r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<style>
  :root {{ color-scheme: light dark; }}
  body {{
    margin: 0;
    padding: 32px 16px;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
    background: #f8fafc;
    color: #0f172a;
    line-height: 1.6;
  }}
  main {{
    max-width: 680px;
    margin: 0 auto;
    background: #ffffff;
    border: 1px solid #e2e8f0;
    border-radius: 14px;
    padding: 28px;
    box-shadow: 0 8px 24px rgba(15, 23, 42, 0.06);
  }}
  .badge {{
    display: inline-block;
    padding: 4px 10px;
    border-radius: 999px;
    font-size: 13px;
    font-weight: 600;
    color: {badge_fg};
    background: {badge_bg};
    margin-bottom: 12px;
  }}
  h1 {{
    margin: 0 0 12px;
    font-size: 22px;
    line-height: 1.35;
  }}
  h2 {{
    margin: 0 0 8px;
    font-size: 16px;
  }}
  p {{
    margin: 0 0 12px;
  }}
  .box {{
    margin-top: 18px;
    padding: 16px;
    border-radius: 10px;
    background: #f1f5f9;
    border: 1px solid #cbd5e1;
  }}
  pre {{
    margin: 10px 0;
    padding: 10px 12px;
    border-radius: 8px;
    background: #0f172a;
    color: #f8fafc;
    overflow-x: auto;
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 13px;
  }}
  code {{
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 0.92em;
    background: rgba(15, 23, 42, 0.06);
    padding: 1px 5px;
    border-radius: 4px;
  }}
  .foot {{
    margin-top: 18px;
    font-size: 13px;
    color: #475569;
  }}
  @media (prefers-color-scheme: dark) {{
    body {{ background: #0b1120; color: #e2e8f0; }}
    main {{ background: #111827; border-color: #1f2937; }}
    .box {{ background: #1e293b; border-color: #334155; }}
    code {{ background: rgba(226, 232, 240, 0.12); }}
    .foot {{ color: #94a3b8; }}
  }}
</style>
</head>
<body>
<main>
  <span class="badge">{badge}</span>
  <h1>{title}</h1>
  <p>{summary_html}</p>
  <p>{next_step_html}</p>
  {mcp_section}
</main>
</body>
</html>"#
    )
}

fn html_escape(input: &str) -> String {
    let mut escaped = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            other => escaped.push(other),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_form_supports_all_hosts_and_optional_hooks() {
        for host in ["codex", "dsh", "antigravity", "claude"] {
            let body = format!("host={host}&hook_mode=fill-pool&action=enable");
            let parsed = parse_form_submission(body.as_bytes()).unwrap();
            assert_eq!(parsed.action, Action::Enable);
            assert_eq!(parsed.host, Some(host));
            assert!(!parsed.enable_hook);
            assert_eq!(parsed.hook_mode, HookMode::FillPool);
        }

        let strict =
            parse_form_submission(b"host=claude&enable_hook=1&hook_mode=strict&action=enable")
                .unwrap();
        assert!(strict.enable_hook);
        assert_eq!(strict.hook_mode, HookMode::Strict);

        let cancel = parse_form_submission(b"action=cancel").unwrap();
        assert_eq!(cancel.action, Action::Cancel);

        assert!(parse_form_submission(b"host=unknown&action=enable").is_err());
        assert!(parse_form_submission(b"host=codex&enable_hook=no&action=enable").is_err());
        assert!(parse_form_submission(b"host=codex&hook_mode=wild&action=enable").is_err());
        assert!(parse_form_submission(b"host=codex&extra=1&action=enable").is_err());
        assert!(
            parse_form_submission(b"host=codex&enable_hook=1&enable_hook=1&action=enable").is_err()
        );
        assert!(
            parse_form_submission(b"host=codex&hook_mode=strict&hook_mode=fill-pool&action=enable")
                .is_err()
        );
    }
}
