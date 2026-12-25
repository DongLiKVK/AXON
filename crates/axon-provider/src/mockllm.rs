//! Scripted loopback HTTP server. Each complete request consumes one FIFO step.
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MockProtocol {
    OpenAi,
    Anthropic,
    Gemini,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockToolCall {
    pub id: String,
    pub name: String,
    pub arguments_json: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MockUsage {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cached_tokens: u64,
}

/// For streaming steps, truncation counts SSE frames, excluding the terminal frame.
#[derive(Debug, Clone)]
pub enum MockStep {
    OpenAiChat {
        model: String,
        stream: bool,
        chunks: Vec<String>,
        reasoning: Option<String>,
        tool_calls: Vec<MockToolCall>,
        usage: Option<MockUsage>,
        truncate_after_chunks: Option<usize>,
        delay_before_first_byte_ms: u64,
    },
    AnthropicMessage {
        model: String,
        stream: bool,
        chunks: Vec<String>,
        thinking: Option<String>,
        tool_calls: Vec<MockToolCall>,
        usage: Option<MockUsage>,
        truncate_after_chunks: Option<usize>,
        delay_before_first_byte_ms: u64,
    },
    GeminiGenerate {
        model: String,
        stream: bool,
        chunks: Vec<String>,
        thought: Option<String>,
        tool_calls: Vec<MockToolCall>,
        usage: Option<MockUsage>,
        truncate_after_chunks: Option<usize>,
        delay_before_first_byte_ms: u64,
    },
    HttpError {
        status: u16,
        body: String,
        retry_after_secs: Option<u64>,
    },
    ModelsList {
        models: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockRecordedRequest {
    pub method: String,
    pub path: String,
    /// Header names are normalized to lowercase.
    pub headers: BTreeMap<String, String>,
    pub body: String,
}

#[derive(Debug, Default)]
struct State {
    steps: Mutex<VecDeque<MockStep>>,
    requests: Mutex<Vec<MockRecordedRequest>>,
    stop: AtomicBool,
}

#[derive(Debug)]
pub struct MockLlmServer {
    port: u16,
    state: Arc<State>,
    worker: Option<JoinHandle<()>>,
}

impl MockLlmServer {
    pub fn start(steps: Vec<MockStep>) -> io::Result<Self> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        let port = listener.local_addr()?.port();
        let state = Arc::new(State {
            steps: Mutex::new(steps.into()),
            ..State::default()
        });
        let shared = Arc::clone(&state);
        let worker = thread::Builder::new()
            .name("mockllm".into())
            .spawn(move || {
                for connection in listener.incoming() {
                    if shared.stop.load(Ordering::Acquire) {
                        break;
                    }
                    match connection {
                        Ok(mut socket) => {
                            let _ = serve(&mut socket, &shared);
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
            })?;
        Ok(Self {
            port,
            state,
            worker: Some(worker),
        })
    }

    pub fn start_dynamic() -> io::Result<Self> {
        Self::start(Vec::new())
    }

    pub fn push_step(&self, step: MockStep) {
        self.state
            .steps
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(step);
    }

    pub fn base_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn recorded_requests(&self) -> Vec<MockRecordedRequest> {
        self.state
            .requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn remaining_steps(&self) -> usize {
        self.state
            .steps
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
}

impl Drop for MockLlmServer {
    fn drop(&mut self) {
        self.state.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, self.port));
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid HTTP request")
}

fn line(reader: &mut impl BufRead) -> io::Result<String> {
    let mut s = String::new();
    reader.read_line(&mut s)?;
    s.strip_suffix("\r\n")
        .map(str::to_owned)
        .ok_or_else(invalid)
}

fn read_request(socket: &TcpStream) -> io::Result<MockRecordedRequest> {
    let mut reader = BufReader::new(socket.take(16 * 1024 * 1024));
    let request = line(&mut reader)?;
    let mut words = request.split_whitespace();
    let method = words.next().ok_or_else(invalid)?.to_owned();
    let path = words.next().ok_or_else(invalid)?.to_owned();
    let mut headers = BTreeMap::new();
    loop {
        let header = line(&mut reader)?;
        if header.is_empty() {
            break;
        }
        let (name, value) = header.split_once(':').ok_or_else(invalid)?;
        headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
    }
    if headers
        .get("expect")
        .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
    {
        (&*socket).write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
    }
    let mut bytes = Vec::new();
    if headers
        .get("transfer-encoding")
        .is_some_and(|v| v.eq_ignore_ascii_case("chunked"))
    {
        loop {
            let size = line(&mut reader)?;
            let n = u64::from_str_radix(size.split(';').next().ok_or_else(invalid)?.trim(), 16)
                .map_err(|_| invalid())?;
            if n == 0 {
                while !line(&mut reader)?.is_empty() {}
                break;
            }
            if reader.by_ref().take(n).read_to_end(&mut bytes)? as u64 != n
                || !line(&mut reader)?.is_empty()
            {
                return Err(invalid());
            }
        }
    } else if let Some(size) = headers.get("content-length") {
        let n = size.parse::<u64>().map_err(|_| invalid())?;
        if reader.take(n).read_to_end(&mut bytes)? as u64 != n {
            return Err(invalid());
        }
    }
    let body = String::from_utf8(bytes).map_err(|_| invalid())?;
    Ok(MockRecordedRequest {
        method,
        path,
        headers,
        body,
    })
}

type UnpackedStep = (
    MockProtocol,
    String,
    bool,
    Vec<String>,
    Option<String>,
    Vec<MockToolCall>,
    Option<MockUsage>,
    Option<usize>,
    u64,
);

fn unpack_step(step: MockStep) -> Result<UnpackedStep, (u16, String, Option<u64>)> {
    use MockStep::*;
    match step {
        HttpError {
            status,
            body,
            retry_after_secs,
        } => Err((status, body, retry_after_secs)),
        ModelsList { models } => {
            let data: Vec<_> = models
                .iter()
                .map(|id| json!({"id":id,"object":"model","created":0,"owned_by":"mock"}))
                .collect();
            Err((200, json!({"object":"list","data":data}).to_string(), None))
        }
        OpenAiChat {
            model,
            stream,
            chunks,
            reasoning,
            tool_calls,
            usage,
            truncate_after_chunks,
            delay_before_first_byte_ms,
        } => Ok((
            MockProtocol::OpenAi,
            model,
            stream,
            chunks,
            reasoning,
            tool_calls,
            usage,
            truncate_after_chunks,
            delay_before_first_byte_ms,
        )),
        AnthropicMessage {
            model,
            stream,
            chunks,
            thinking,
            tool_calls,
            usage,
            truncate_after_chunks,
            delay_before_first_byte_ms,
        } => Ok((
            MockProtocol::Anthropic,
            model,
            stream,
            chunks,
            thinking,
            tool_calls,
            usage,
            truncate_after_chunks,
            delay_before_first_byte_ms,
        )),
        GeminiGenerate {
            model,
            stream,
            chunks,
            thought,
            tool_calls,
            usage,
            truncate_after_chunks,
            delay_before_first_byte_ms,
        } => Ok((
            MockProtocol::Gemini,
            model,
            stream,
            chunks,
            thought,
            tool_calls,
            usage,
            truncate_after_chunks,
            delay_before_first_byte_ms,
        )),
    }
}

fn serve(socket: &mut TcpStream, state: &State) -> io::Result<()> {
    socket.set_read_timeout(Some(Duration::from_millis(500)))?;
    socket.set_write_timeout(Some(Duration::from_millis(500)))?;
    let request = read_request(socket)?;
    state
        .requests
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(request);
    let step = state
        .steps
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .pop_front();
    let Some(step) = step else {
        return respond(socket, 500, "{\"error\":\"mock script exhausted\"}", None);
    };
    let (protocol, model, stream, chunks, reasoning, tools, usage, limit, mut delay) =
        match unpack_step(step) {
            Ok(unpacked) => unpacked,
            Err((status, body, retry_after)) => return respond(socket, status, &body, retry_after),
        };
    while delay > 0 {
        if state.stop.load(Ordering::Acquire) {
            return Ok(());
        }
        let slice = delay.min(25);
        thread::sleep(Duration::from_millis(slice));
        delay -= slice;
    }
    let reply = Reply {
        model,
        chunks,
        reasoning,
        tools,
        usage,
    };
    let (body, frames) = match protocol {
        MockProtocol::OpenAi => reply.openai(),
        MockProtocol::Anthropic => reply.anthropic(),
        MockProtocol::Gemini => reply.gemini(),
    };
    if !stream {
        return respond(socket, 200, &body.to_string(), None);
    }
    let length: usize = frames.iter().map(String::len).sum();
    write!(
        socket,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n"
    )?;
    let count = limit.map_or(frames.len(), |k| k.min(frames.len().saturating_sub(1)));
    for frame in frames.iter().take(count) {
        socket.write_all(frame.as_bytes())?;
    }
    Ok(())
}

fn respond(socket: &mut TcpStream, status: u16, body: &str, retry: Option<u64>) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        529 => "Overloaded",
        _ => "Mock Response",
    };
    write!(
        socket,
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    )?;
    if let Some(seconds) = retry {
        write!(socket, "Retry-After: {seconds}\r\n")?;
    }
    write!(socket, "\r\n{body}")
}

struct Reply {
    model: String,
    chunks: Vec<String>,
    reasoning: Option<String>,
    tools: Vec<MockToolCall>,
    usage: Option<MockUsage>,
}

impl MockToolCall {
    fn args(&self) -> Value {
        serde_json::from_str(&self.arguments_json).unwrap_or_else(|_| json!({}))
    }
}

impl Reply {
    fn openai(&self) -> (Value, Vec<String>) {
        let finish = if self.tools.is_empty() {
            "stop"
        } else {
            "tool_calls"
        };
        let mut message = json!({"role":"assistant","content":self.chunks.concat()});
        let mut frames = Vec::new();
        let chunk = |delta: Value, reason: Option<&str>| {
            let data = json!({"id":"chatcmpl-mock","object":"chat.completion.chunk","created":0,
                "model":self.model,"choices":[{"index":0,"delta":delta,"finish_reason":reason}]});
            format!("data: {data}\n\n")
        };
        if let Some(reasoning) = &self.reasoning {
            message["reasoning_content"] = json!(reasoning);
            frames.push(chunk(json!({"reasoning_content":reasoning}), None));
        }
        for text in &self.chunks {
            frames.push(chunk(json!({"content":text}), None));
        }
        let mut calls = Vec::new();
        for (index, tool) in self.tools.iter().enumerate() {
            let mut call = json!({"id":tool.id,"type":"function","function":{"name":tool.name,"arguments":tool.arguments_json}});
            calls.push(call.clone());
            call["index"] = json!(index);
            frames.push(chunk(json!({"tool_calls":[call]}), None));
        }
        if !calls.is_empty() {
            message["tool_calls"] = json!(calls);
        }
        frames.push(chunk(json!({}), Some(finish)));
        let mut body = json!({"id":"chatcmpl-mock","object":"chat.completion","created":0,
            "model":self.model,"choices":[{"index":0,"message":message,"finish_reason":finish}]});
        if let Some(u) = &self.usage {
            let usage = json!({"prompt_tokens":u.prompt_tokens,"completion_tokens":u.completion_tokens,
                "total_tokens":u.prompt_tokens.saturating_add(u.completion_tokens),
                "prompt_tokens_details":{"cached_tokens":u.cached_tokens}});
            body["usage"] = usage.clone();
            let data = json!({"id":"chatcmpl-mock","model":self.model,"object":"chat.completion.chunk","created":0,"choices":[],"usage":usage});
            frames.push(format!("data: {data}\n\n"));
        }
        frames.push("data: [DONE]\n\n".into());
        (body, frames)
    }

    fn anthropic(&self) -> (Value, Vec<String>) {
        let finish = if self.tools.is_empty() {
            "end_turn"
        } else {
            "tool_use"
        };
        let mut body = json!({"id":"msg_mock","type":"message","role":"assistant","model":self.model,
            "content":[],"stop_reason":null,"stop_sequence":null});
        if let Some(u) = &self.usage {
            body["usage"] = json!({"input_tokens":u.prompt_tokens,"output_tokens":0,"cache_read_input_tokens":u.cached_tokens});
        }
        let mut frames = vec![event("message_start", json!({"message":body}))];
        let mut content = Vec::new();
        let mut block = |start: Value, deltas: Vec<Value>, complete: Value| {
            let index = content.len();
            content.push(complete);
            frames.push(event(
                "content_block_start",
                json!({"index":index,"content_block":start}),
            ));
            for delta in deltas {
                frames.push(event(
                    "content_block_delta",
                    json!({"index":index,"delta":delta}),
                ));
            }
            frames.push(event("content_block_stop", json!({"index":index})));
        };
        if let Some(t) = &self.reasoning {
            block(
                json!({"type":"thinking","thinking":""}),
                vec![json!({"type":"thinking_delta","thinking":t})],
                json!({"type":"thinking","thinking":t}),
            );
        }
        if !self.chunks.is_empty() {
            block(
                json!({"type":"text","text":""}),
                self.chunks
                    .iter()
                    .map(|s| json!({"type":"text_delta","text":s}))
                    .collect(),
                json!({"type":"text","text":self.chunks.concat()}),
            );
        }
        for tool in &self.tools {
            let start = json!({"type":"tool_use","id":tool.id,"name":tool.name,"input":{}});
            let mut complete = start.clone();
            complete["input"] = tool.args();
            block(
                start,
                vec![json!({"type":"input_json_delta","partial_json":tool.arguments_json})],
                complete,
            );
        }
        body["content"] = json!(content);
        body["stop_reason"] = json!(finish);
        let mut delta = json!({"delta":{"stop_reason":finish,"stop_sequence":null}});
        if let Some(u) = &self.usage {
            body["usage"]["output_tokens"] = json!(u.completion_tokens);
            delta["usage"] = json!({"output_tokens":u.completion_tokens});
        }
        frames.push(event("message_delta", delta));
        frames.push(event("message_stop", json!({})));
        (body, frames)
    }

    fn gemini(&self) -> (Value, Vec<String>) {
        let mut parts = Vec::new();
        if let Some(t) = &self.reasoning {
            parts.push(json!({"thought":true,"text":t}));
        }
        parts.extend(self.chunks.iter().map(|s| json!({"text":s})));
        for tool in &self.tools {
            parts.push(json!({"functionCall":{"id":tool.id,"name":tool.name,"args":tool.args()}}));
        }
        let mut frames = Vec::new();
        for part in &parts {
            let data = json!({"modelVersion":self.model,"candidates":[{"index":0,"content":{"role":"model","parts":[part]}}]});
            frames.push(format!("data: {data}\n\n"));
        }
        let mut body = json!({"modelVersion":self.model,"candidates":[{"index":0,"finishReason":"STOP","content":{"role":"model","parts":[]}}]});
        if let Some(u) = &self.usage {
            body["usageMetadata"] = json!({"promptTokenCount":u.prompt_tokens,"candidatesTokenCount":u.completion_tokens,
                "cachedContentTokenCount":u.cached_tokens,"totalTokenCount":u.prompt_tokens.saturating_add(u.completion_tokens)});
        }
        frames.push(format!("data: {body}\n\n"));
        body["candidates"][0]["content"]["parts"] = json!(parts);
        (body, frames)
    }
}

fn event(name: &str, mut data: Value) -> String {
    data["type"] = json!(name);
    format!("event: {name}\ndata: {data}\n\n")
}
