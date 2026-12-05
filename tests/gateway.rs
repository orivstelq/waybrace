use std::fmt::Write as _;
use std::net::{Ipv4Addr, SocketAddr};
use std::process::Stdio;
use std::time::Duration;

use reqwest::{Client, Response, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::process::{Child, ChildStdout, Command};
use tokio::time::{Instant, timeout};

const WAIT: Duration = Duration::from_secs(5);
const TEST_PROMPT: &str = "TEST_SENTINEL_PROMPT_71";
const PROVIDER_DIAGNOSTIC: &str = "TEST_SENTINEL_UPSTREAM_DETAIL_81";

struct Gateway {
    address: SocketAddr,
    child: Child,
    stdout: BufReader<ChildStdout>,
    _directory: TempDir,
    gateway_token: String,
    mock_token: String,
    mock: TcpListener,
    client: Client,
}

fn token(prefix: &str) -> String {
    let mut random = [0_u8; 32];
    getrandom::fill(&mut random).unwrap();
    random.iter().fold(prefix.to_owned(), |mut output, byte| {
        write!(output, "{byte:02x}").unwrap();
        output
    })
}

fn digest(value: &str) -> String {
    Sha256::digest(value)
        .iter()
        .fold(String::new(), |mut output, byte| {
            write!(output, "{byte:02x}").unwrap();
            output
        })
}

async fn listener() -> TcpListener {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
}

fn executable() -> Command {
    Command::new(env!("CARGO_BIN_EXE_waybrace"))
}

fn configuration(address: SocketAddr, upstream: &str, gateway_token: &str) -> String {
    format!(
        "version = 1\nlistener = '{address}'\n\
        [gateway.mock]\nendpoint = '{upstream}'\ncredential_env = 'WB_TEST_MOCK_TOKEN'\n\
        [gateway.models]\nz-chat = 'mock-z'\na-chat = 'mock-a'\nrestricted = 'mock-restricted'\n\
        [gateway.keys.dev]\nsha256 = '{}'\naliases = ['z-chat', 'a-chat']\n",
        digest(gateway_token)
    )
}

impl Gateway {
    async fn start(settings: &str) -> Self {
        let mock = listener().await;
        let address_reservation = listener().await;
        let address = address_reservation.local_addr().unwrap();
        let endpoint = format!("http://{}/v1/chat/completions", mock.local_addr().unwrap());
        let gateway_token = token("wb_dev_");
        let mock_token = token("wb_mock_");
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("gateway.toml");
        std::fs::write(
            &path,
            format!(
                "{}{settings}",
                configuration(address, &endpoint, &gateway_token)
            ),
        )
        .unwrap();
        let mut command = executable();
        command
            .arg("serve")
            .arg("--config")
            .arg(&path)
            .env("WB_TEST_MOCK_TOKEN", &mock_token)
            .env("TOKIO_WORKER_THREADS", "2");
        // Any accidental use of an inherited proxy sends the request to a closed
        // port on this fixture's own listener, rather than to the mock.
        let proxy = format!("http://{address}");
        for name in ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"] {
            command.env(name, &proxy);
        }
        command.env("NO_PROXY", "").env("no_proxy", "");
        drop(address_reservation);
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut ready = String::new();
        timeout(WAIT, stdout.read_line(&mut ready))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ready.trim(), format!("Listening on {address}."));
        let client = Client::builder().no_proxy().timeout(WAIT).build().unwrap();
        Self {
            address,
            child,
            stdout,
            _directory: directory,
            gateway_token,
            mock_token,
            mock,
            client,
        }
    }

    fn chat(&self, input: Value) -> reqwest::RequestBuilder {
        self.client
            .post(format!("http://{}/v1/chat/completions", self.address))
            .bearer_auth(&self.gateway_token)
            .json(&input)
    }

    fn models(&self) -> reqwest::RequestBuilder {
        self.client
            .get(format!("http://{}/v1/models", self.address))
    }

    async fn upstream(&self) -> (TcpStream, Value) {
        let (stream, _) = timeout(WAIT, self.mock.accept()).await.unwrap().unwrap();
        let mut stream = BufReader::new(stream);
        let (headers, body) = timeout(WAIT, async {
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                headers.push_str(&line);
            }
            let mut body = vec![
                0;
                headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().unwrap())
                    })
                    .unwrap()
            ];
            stream.read_exact(&mut body).await.unwrap();
            (headers, body)
        })
        .await
        .unwrap();
        assert!(headers.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
        assert!(
            headers
                .lines()
                .any(|line| line == format!("authorization: Bearer {}", self.mock_token))
        );
        assert!(!headers.contains(&self.gateway_token));
        assert!(!headers.contains("x-test-client-header:"));
        (stream.into_inner(), serde_json::from_slice(&body).unwrap())
    }

    async fn no_upstream_request(&self) {
        assert!(
            timeout(Duration::from_millis(60), self.mock.accept())
                .await
                .is_err()
        );
    }

    async fn wait_for_capacity(&self) {
        timeout(WAIT, async {
            loop {
                let response = self
                    .models()
                    .bearer_auth(&self.gateway_token)
                    .send()
                    .await
                    .unwrap();
                if response.status() == StatusCode::OK {
                    break;
                }
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("request permit released");
    }

    #[cfg(unix)]
    async fn terminate(&mut self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.child.id().unwrap().to_string()])
            .status()
            .await
            .unwrap();
        assert!(status.success());
    }
}

fn chat_input(stream: bool) -> Value {
    json!({"model": "a-chat", "messages": [{"role":"user","content":TEST_PROMPT}], "stream": stream})
}

fn upstream_completion(usage: Option<Value>) -> Value {
    json!({
        "id": "mock-supplied-id", "model": "mock-a",
        "choices": [{"index": 0, "message": {"role":"assistant", "content":"local reply"}, "finish_reason":"stop"}],
        "usage": usage,
    })
}

fn usage() -> Value {
    json!({"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5})
}

async fn http_reply(socket: &mut TcpStream, status: &str, content_type: &str, body: &[u8]) {
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body).await.unwrap();
}

async fn sse_start(socket: &mut TcpStream) {
    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await.unwrap();
}

async fn wire_chunk(socket: &mut TcpStream, body: &[u8]) -> std::io::Result<()> {
    socket
        .write_all(format!("{:x}\r\n", body.len()).as_bytes())
        .await?;
    socket.write_all(body).await?;
    socket.write_all(b"\r\n").await
}

async fn sse_end(socket: &mut TcpStream) {
    socket.write_all(b"0\r\n\r\n").await.unwrap();
}

const TEXT: &[u8] = b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n";
const FINISH: &[u8] =
    b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n";
const DONE: &[u8] = b"data: [DONE]\n\n";

fn request_id(response: &Response) -> String {
    let id = response.headers()["x-request-id"].to_str().unwrap();
    assert!(id.starts_with("wb-"));
    id.to_owned()
}

async fn assert_error(response: Response, status: StatusCode, code: &str) {
    assert_eq!(response.status(), status);
    request_id(&response);
    let body = response.text().await.unwrap();
    for secret in [TEST_PROMPT, PROVIDER_DIAGNOSTIC] {
        assert!(!body.contains(secret));
    }
    let error: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(error["error"]["code"], code);
    assert!(error["error"]["message"].is_string());
    assert!(error["error"]["type"].is_string());
}

#[tokio::test]
async fn credentials_alias_access_and_deterministic_local_discovery() {
    let server = Gateway::start("").await;
    for invalid in [
        None,
        Some("Basic opaque".to_owned()),
        Some(format!("Bearer {}", token("wb_dev_"))),
    ] {
        let mut request = server.models();
        if let Some(value) = invalid {
            request = request.header("authorization", value);
        }
        assert_error(
            request.send().await.unwrap(),
            StatusCode::UNAUTHORIZED,
            "invalid_api_key",
        )
        .await;
    }
    let duplicate = server
        .models()
        .bearer_auth(&server.gateway_token)
        .header("authorization", format!("Bearer {}", server.gateway_token));
    assert_error(
        duplicate.send().await.unwrap(),
        StatusCode::UNAUTHORIZED,
        "invalid_api_key",
    )
    .await;

    let response = server
        .models()
        .bearer_auth(&server.gateway_token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    request_id(&response);
    let response: Value = response.json().await.unwrap();
    assert_eq!(response["object"], "list");
    let models = response["data"].as_array().unwrap();
    assert_eq!(
        models
            .iter()
            .map(|model| model["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["a-chat", "z-chat"]
    );
    for (alias, status, code) in [
        ("missing", StatusCode::NOT_FOUND, "model_not_found"),
        ("restricted", StatusCode::FORBIDDEN, "model_forbidden"),
    ] {
        let mut request = chat_input(false);
        request["model"] = json!(alias);
        assert_error(server.chat(request).send().await.unwrap(), status, code).await;
    }
    server.no_upstream_request().await;
}

#[tokio::test]
async fn invalid_chat_input_keeps_prompts_private_and_never_dispatches() {
    let server =
        Gateway::start("[gateway.limits]\nrequest_bytes=1024\nmessages=2\nmax_output_tokens=16\n")
            .await;
    let mut cases = vec![
        "{".to_owned(),
        r#"{"model":"a-chat","model":"z-chat","messages":[{"role":"user","content":"hello"}]}"#
            .to_owned(),
        r#"{"model":"a-chat","messages":[{"role":"user","content":"first","content":"second"}]}"#
            .to_owned(),
    ];
    for (field, field_value) in [
        ("tools", json!([])),
        ("functions", json!([])),
        ("temperature", json!(0.1)),
        ("stream_options", json!({"include_usage":true})),
        ("n", json!(2)),
        ("url", json!("http://127.0.0.1:1")),
        ("max_tokens", json!(17)),
        ("max_tokens", json!(0)),
        ("max_tokens", Value::Null),
        (
            "messages",
            json!([{"role":"developer","content":TEST_PROMPT}]),
        ),
        (
            "messages",
            json!([{"role":"user","content":"one"},{"role":"system","content":TEST_PROMPT}]),
        ),
        (
            "messages",
            json!([{"role":"assistant","content":TEST_PROMPT}]),
        ),
        (
            "messages",
            json!([{"role":"user","content":[{"type":"image_url"}]}]),
        ),
        (
            "messages",
            json!([{"role":"user","content":"1"},{"role":"user","content":"2"},{"role":"user","content":"3"}]),
        ),
    ] {
        let mut value = chat_input(false);
        value[field] = field_value;
        cases.push(value.to_string());
    }
    for body in cases {
        let response = server
            .chat(chat_input(false))
            .body(body)
            .send()
            .await
            .unwrap();
        assert_error(response, StatusCode::BAD_REQUEST, "invalid_request").await;
    }
    let mut oversized = chat_input(false);
    oversized["messages"][0]["content"] = json!("a".repeat(1024));
    assert_error(
        server.chat(oversized).send().await.unwrap(),
        StatusCode::PAYLOAD_TOO_LARGE,
        "request_too_large",
    )
    .await;
    server.no_upstream_request().await;
}

#[tokio::test]
async fn completion_translates_alias_and_only_reports_valid_usage() {
    let server = Gateway::start("[gateway.limits]\nmax_output_tokens=32\n").await;
    for counters in [Some(usage()), None, Some(json!({"prompt_tokens": 2}))] {
        let expected = counters
            .as_ref()
            .filter(|counters| counters.get("total_tokens").is_some())
            .cloned();
        let client = tokio::spawn(
            server
                .chat(chat_input(false))
                .header("x-test-client-header", "private")
                .send(),
        );
        let (mut upstream, input) = server.upstream().await;
        assert_eq!(input["model"], "mock-a");
        assert_eq!(input["max_tokens"], 32);
        assert_eq!(input["messages"][0]["content"], TEST_PROMPT);
        http_reply(
            &mut upstream,
            "200 OK",
            "application/json",
            upstream_completion(counters).to_string().as_bytes(),
        )
        .await;
        let response = client.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let id = request_id(&response);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["id"], format!("chatcmpl-{id}"));
        assert_eq!(body["object"], "chat.completion");
        assert_eq!(body["model"], "a-chat");
        assert_eq!(body["choices"][0]["message"]["content"], "local reply");
        assert_eq!(body["choices"][0]["finish_reason"], "stop");
        assert_eq!(body.get("usage").cloned(), expected);
    }
}

#[tokio::test]
async fn rejected_upstream_responses_are_sanitized_and_never_retried() {
    let server = Gateway::start("[gateway.limits]\nresponse_bytes=2048\nframe_bytes=512\n").await;
    for (status, body, expected, code) in [
        (
            "429 Too Many Requests",
            PROVIDER_DIAGNOSTIC.to_owned(),
            StatusCode::SERVICE_UNAVAILABLE,
            "upstream_unavailable",
        ),
        (
            "500 Internal Server Error",
            PROVIDER_DIAGNOSTIC.to_owned(),
            StatusCode::SERVICE_UNAVAILABLE,
            "upstream_unavailable",
        ),
        (
            "400 Bad Request",
            PROVIDER_DIAGNOSTIC.to_owned(),
            StatusCode::BAD_GATEWAY,
            "upstream_response",
        ),
        (
            "200 OK",
            PROVIDER_DIAGNOSTIC.to_owned(),
            StatusCode::BAD_GATEWAY,
            "upstream_response",
        ),
        (
            "200 OK",
            "x".repeat(2049),
            StatusCode::BAD_GATEWAY,
            "upstream_response",
        ),
    ] {
        let client = tokio::spawn(server.chat(chat_input(false)).send());
        let (mut upstream, _) = server.upstream().await;
        http_reply(&mut upstream, status, "application/json", body.as_bytes()).await;
        assert_error(client.await.unwrap().unwrap(), expected, code).await;
    }
    let client = tokio::spawn(server.chat(chat_input(false)).send());
    let (mut upstream, _) = server.upstream().await;
    let trap = listener().await;
    upstream.write_all(format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{}/trap\r\nContent-Length: 0\r\n\r\n", trap.local_addr().unwrap()).as_bytes()).await.unwrap();
    assert_error(
        client.await.unwrap().unwrap(),
        StatusCode::BAD_GATEWAY,
        "upstream_response",
    )
    .await;
    assert!(
        timeout(Duration::from_millis(60), trap.accept())
            .await
            .is_err()
    );
    server.no_upstream_request().await;
}

#[tokio::test]
async fn streaming_reassembles_frames_and_normalizes_usage_and_identity() {
    let server = Gateway::start("").await;
    let mut client = tokio::spawn(server.chat(chat_input(true)).send());
    let (mut upstream, input) = server.upstream().await;
    assert_eq!(input["stream_options"], json!({"include_usage":true}));
    sse_start(&mut upstream).await;
    wire_chunk(
        &mut upstream,
        b": heartbeat\r\n\r\nevent: ping\r\ndata: ping\r\n\r\n",
    )
    .await
    .unwrap();
    wire_chunk(
        &mut upstream,
        b"data: {\"choices\":[\r\ndata: {\"index\":0,\"delta\":{\"content\":\"caf\xc3",
    )
    .await
    .unwrap();
    assert!(
        timeout(Duration::from_millis(60), &mut client)
            .await
            .is_err()
    );
    wire_chunk(&mut upstream, b"\xa9\"},\"finish_reason\":null}]}\r\n\r\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n").await.unwrap();
    wire_chunk(
        &mut upstream,
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[],"usage":usage()})
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    sse_end(&mut upstream).await;
    let response = client.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let id = request_id(&response);
    let body = response.text().await.unwrap();
    let frames: Vec<_> = body
        .split("\n\n")
        .filter(|frame| !frame.is_empty())
        .collect();
    assert_eq!(frames.len(), 4);
    assert_eq!(frames[3], "data: [DONE]");
    let chunks: Vec<Value> = frames[..3]
        .iter()
        .map(|frame| serde_json::from_str(frame.strip_prefix("data: ").unwrap()).unwrap())
        .collect();
    for chunk in &chunks {
        assert_eq!(chunk["id"], format!("chatcmpl-{id}"));
        assert_eq!(chunk["model"], "a-chat");
    }
    assert_eq!(
        chunks[0]["choices"][0]["delta"],
        json!({"role":"assistant","content":"café"})
    );
    assert_eq!(chunks[1]["choices"][0]["finish_reason"], "stop");
    assert_eq!(chunks[2]["usage"], usage());
    assert_eq!(chunks[2]["choices"], json!([]));
}

#[tokio::test]
async fn empty_stream_requires_finish_and_done_before_success_headers() {
    let server = Gateway::start("").await;
    let mut client = tokio::spawn(server.chat(chat_input(true)).send());
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    wire_chunk(&mut upstream, FINISH).await.unwrap();
    assert!(
        timeout(Duration::from_millis(60), &mut client)
            .await
            .is_err()
    );
    wire_chunk(&mut upstream, DONE).await.unwrap();
    let response = client.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.text().await.unwrap();
    assert!(body.contains("\"finish_reason\":\"stop\""));
    assert!(body.ends_with("data: [DONE]\n\n"));
}

#[tokio::test]
async fn pre_commit_failures_return_normal_errors_and_total_response_is_bounded() {
    let server = Gateway::start("[gateway.limits]\nframe_bytes=128\nresponse_bytes=1024\n").await;
    for body in [
        format!("data: {PROVIDER_DIAGNOSTIC}\n\n").into_bytes(),
        DONE.to_vec(),
        FINISH.to_vec(),
        format!("data: {}\n\n", "a".repeat(128)).into_bytes(),
        ": comment\n\n".repeat(100).into_bytes(),
    ] {
        let client = tokio::spawn(server.chat(chat_input(true)).send());
        let (mut upstream, _) = server.upstream().await;
        sse_start(&mut upstream).await;
        wire_chunk(&mut upstream, &body).await.unwrap();
        sse_end(&mut upstream).await;
        assert_error(
            client.await.unwrap().unwrap(),
            StatusCode::BAD_GATEWAY,
            "upstream_response",
        )
        .await;
    }
}

#[tokio::test]
async fn committed_failures_abort_without_finish_or_done() {
    let server = Gateway::start("").await;
    for tail in [Some(b"data: {broken}\n\n".as_slice()), Some(FINISH), None] {
        let client = tokio::spawn(server.chat(chat_input(true)).send());
        let (mut upstream, _) = server.upstream().await;
        sse_start(&mut upstream).await;
        wire_chunk(&mut upstream, TEXT).await.unwrap();
        let mut response = client.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        request_id(&response);
        let text = response.chunk().await.unwrap().unwrap();
        assert!(String::from_utf8_lossy(&text).contains("hello"));
        if let Some(tail) = tail {
            wire_chunk(&mut upstream, tail).await.unwrap();
            sse_end(&mut upstream).await;
        }
        drop(upstream);
        assert!(
            response.chunk().await.is_err(),
            "failed stream must abort instead of completing"
        );
    }
    server.no_upstream_request().await;
}

#[tokio::test]
async fn failure_in_same_upstream_read_as_first_output_still_aborts_committed_response() {
    let server = Gateway::start("").await;
    let client = tokio::spawn(server.chat(chat_input(true)).send());
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    let mut body = TEXT.to_vec();
    body.extend_from_slice(b"data: {broken}\n\n");
    wire_chunk(&mut upstream, &body).await.unwrap();
    let mut response = client.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(String::from_utf8_lossy(&response.chunk().await.unwrap().unwrap()).contains("hello"));
    assert!(response.chunk().await.is_err());
}

#[tokio::test]
async fn refused_local_connection_maps_to_unavailable() {
    let server = Gateway::start("").await;
    let request = server.chat(chat_input(false));
    drop(server.mock);
    assert_error(
        request.send().await.unwrap(),
        StatusCode::SERVICE_UNAVAILABLE,
        "upstream_unavailable",
    )
    .await;
}

#[tokio::test]
async fn staged_response_timeouts_and_idle_close_upstream() {
    let server = Gateway::start("[gateway.timeouts]\nconnect_ms=75\nupstream_header_ms=150\nfirst_event_ms=180\nidle_ms=300\nattempt_ms=1500\nrequest_ms=1700\n").await;
    let client = tokio::spawn(server.chat(chat_input(false)).send());
    let (mut upstream, _) = server.upstream().await;
    assert_error(
        client.await.unwrap().unwrap(),
        StatusCode::GATEWAY_TIMEOUT,
        "upstream_timeout",
    )
    .await;
    assert_socket_closed(&mut upstream).await;

    let client = tokio::spawn(server.chat(chat_input(true)).send());
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    wire_chunk(&mut upstream, b": heartbeat\n\n").await.unwrap();
    assert_error(
        client.await.unwrap().unwrap(),
        StatusCode::GATEWAY_TIMEOUT,
        "upstream_timeout",
    )
    .await;
    assert_socket_closed(&mut upstream).await;

    let client = tokio::spawn(server.chat(chat_input(true)).send());
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    wire_chunk(&mut upstream, TEXT).await.unwrap();
    let mut response = client.await.unwrap().unwrap();
    assert!(response.chunk().await.unwrap().is_some());
    assert!(response.chunk().await.is_err());
    assert_socket_closed(&mut upstream).await;
}

async fn assert_socket_closed(socket: &mut TcpStream) {
    let result = timeout(WAIT, socket.read(&mut [0_u8])).await.unwrap();
    assert!(
        matches!(result, Ok(0))
            || result.is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionReset)
    );
}

async fn raw_chat(server: &Gateway, small_receive_buffer: bool) -> TcpStream {
    let socket = TcpSocket::new_v4().unwrap();
    if small_receive_buffer {
        socket.set_recv_buffer_size(4096).unwrap();
    }
    let mut stream = socket.connect(server.address).await.unwrap();
    let content = chat_input(true).to_string();
    stream.write_all(format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{content}",
        server.address, server.gateway_token, content.len()
    ).as_bytes()).await.unwrap();
    stream
}

async fn raw_headers(socket: &mut TcpStream) -> String {
    timeout(WAIT, async {
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            assert!(headers.len() < 4096);
            headers.push(socket.read_u8().await.unwrap());
        }
        String::from_utf8(headers).unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn request_slot_survives_headers_and_is_reclaimed_on_disconnect() {
    let server = Gateway::start("[gateway.limits]\nrequests=1\n").await;
    let mut client = raw_chat(&server, false).await;
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    wire_chunk(&mut upstream, TEXT).await.unwrap();
    assert!(raw_headers(&mut client).await.starts_with("HTTP/1.1 200"));
    // The client has consumed just the headers. No downstream token was read.
    assert_error(
        server
            .models()
            .bearer_auth(&server.gateway_token)
            .send()
            .await
            .unwrap(),
        StatusCode::SERVICE_UNAVAILABLE,
        "capacity_exhausted",
    )
    .await;
    drop(client);
    assert_socket_closed(&mut upstream).await;
    server.wait_for_capacity().await;
}

#[tokio::test]
async fn disconnect_before_commit_drops_the_upstream_request() {
    let server = Gateway::start("[gateway.limits]\nrequests=1\n").await;
    let client = raw_chat(&server, false).await;
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    drop(client);
    assert_socket_closed(&mut upstream).await;
    server.wait_for_capacity().await;
}

#[tokio::test]
async fn request_slot_is_reclaimed_after_successful_stream() {
    let server = Gateway::start("[gateway.limits]\nrequests=1\n").await;
    let client = tokio::spawn(server.chat(chat_input(true)).send());
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    wire_chunk(&mut upstream, TEXT).await.unwrap();
    let response = client.await.unwrap().unwrap();
    assert_error(
        server
            .models()
            .bearer_auth(&server.gateway_token)
            .send()
            .await
            .unwrap(),
        StatusCode::SERVICE_UNAVAILABLE,
        "capacity_exhausted",
    )
    .await;
    wire_chunk(&mut upstream, FINISH).await.unwrap();
    wire_chunk(&mut upstream, DONE).await.unwrap();
    assert!(response.text().await.unwrap().ends_with("data: [DONE]\n\n"));
    server.wait_for_capacity().await;
}

#[tokio::test]
async fn downstream_backpressure_does_not_extend_the_request_deadline() {
    let server = Gateway::start("[gateway.limits]\nrequests=1\nresponse_bytes=8388608\nframe_bytes=16384\n\
        [gateway.timeouts]\nconnect_ms=100\nupstream_header_ms=300\nfirst_event_ms=300\nidle_ms=1200\nattempt_ms=1200\nrequest_ms=1200\n").await;
    let mut client = raw_chat(&server, true).await;
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    wire_chunk(&mut upstream, TEXT).await.unwrap();
    assert!(raw_headers(&mut client).await.starts_with("HTTP/1.1 200"));
    let content = "a".repeat(8192);
    let event = format!(
        "data: {}\n\n",
        json!({"choices":[{"index":0,"delta":{"content":content},"finish_reason":null}]})
    );
    let writing = async {
        for _ in 0..800 {
            wire_chunk(&mut upstream, event.as_bytes()).await?;
        }
        Ok::<_, std::io::Error>(())
    };
    let result = timeout(Duration::from_millis(400), writing).await;
    assert!(result.is_err(), "mock experienced downstream backpressure");
    assert_error(
        server
            .models()
            .bearer_auth(&server.gateway_token)
            .send()
            .await
            .unwrap(),
        StatusCode::SERVICE_UNAVAILABLE,
        "capacity_exhausted",
    )
    .await;
    assert_socket_closed(&mut upstream).await;
    server.wait_for_capacity().await;
    drop(client);
}

#[tokio::test]
async fn global_ingress_bounds_slow_headers() {
    let server = Gateway::start(
        "[gateway.limits]\ningress=1\nrequests=1\n[gateway.timeouts]\ningress_header_ms=400\n",
    )
    .await;
    let mut slow = TcpStream::connect(server.address).await.unwrap();
    slow.write_all(b"GET /v1/models HTTP/1.1\r\nHost: ")
        .await
        .unwrap();
    let mut other = tokio::spawn(server.models().bearer_auth(&server.gateway_token).send());
    assert!(
        timeout(Duration::from_millis(80), &mut other)
            .await
            .is_err()
    );
    let response = timeout(WAIT, other).await.unwrap().unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[cfg(unix)]
#[tokio::test]
async fn bounded_shutdown_cancels_an_active_stream_and_captured_output_is_sanitized() {
    let mut server = Gateway::start("[gateway.timeouts]\nshutdown_ms=150\n").await;
    let client = tokio::spawn(server.chat(chat_input(true)).send());
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    wire_chunk(&mut upstream, TEXT).await.unwrap();
    let mut response = client.await.unwrap().unwrap();
    assert!(response.chunk().await.unwrap().is_some());
    let started = Instant::now();
    server.terminate().await;
    let status = timeout(Duration::from_secs(2), server.child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(response.chunk().await.is_err());
    assert_socket_closed(&mut upstream).await;
    let mut captured = String::new();
    server.stdout.read_to_string(&mut captured).await.unwrap();
    server
        .child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut captured)
        .await
        .unwrap();
    for secret in [
        &server.gateway_token,
        &server.mock_token,
        TEST_PROMPT,
        PROVIDER_DIAGNOSTIC,
    ] {
        assert!(!captured.contains(secret));
    }
}

#[tokio::test]
async fn static_validation_blocks_external_egress_and_serve_rejects_wrong_mock_secret() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("waybrace.toml");
    let mock = listener().await;
    let gateway_token = token("wb_dev_");
    for endpoint in [
        "https://api.openai.com/v1/chat/completions",
        "http://localhost:1234/v1/chat/completions",
        "http://192.0.2.1:1234/v1/chat/completions",
        "http://127.0.0.1:1234/v1/chat/completions?secret=key",
    ] {
        std::fs::write(
            &path,
            configuration("127.0.0.1:8080".parse().unwrap(), endpoint, &gateway_token),
        )
        .unwrap();
        let output = executable()
            .args(["check-config", "--config"])
            .arg(&path)
            .output()
            .await
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(!String::from_utf8_lossy(&output.stderr).contains(endpoint));
    }
    let endpoint = format!("http://{}/v1/chat/completions", mock.local_addr().unwrap());
    std::fs::write(
        &path,
        configuration("127.0.0.1:8080".parse().unwrap(), &endpoint, &gateway_token),
    )
    .unwrap();
    let check = executable()
        .args(["check-config", "--config"])
        .arg(&path)
        .env_remove("WB_TEST_MOCK_TOKEN")
        .output()
        .await
        .unwrap();
    assert!(check.status.success());
    let fake_external_key = "TEST_SENTINEL_COMMERCIAL_TOKEN_87";
    let serve = executable()
        .args(["serve", "--config"])
        .arg(&path)
        .env("WB_TEST_MOCK_TOKEN", fake_external_key)
        .output()
        .await
        .unwrap();
    assert_eq!(serve.status.code(), Some(1));
    assert!(serve.stdout.is_empty());
    let error = String::from_utf8(serve.stderr).unwrap();
    assert!(error.contains("Mock credential"));
    assert!(!error.contains(fake_external_key));
    assert!(
        timeout(Duration::from_millis(60), mock.accept())
            .await
            .is_err()
    );
}
