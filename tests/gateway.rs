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
    directory: TempDir,
    anthropic_token: Option<String>,
    gateway_token: String,
    mock_token: String,
    mock: TcpListener,
    client: Client,
}

fn private_directory() -> TempDir {
    use std::os::unix::fs::PermissionsExt;
    let template = std::fs::Permissions::from_mode(0o700);
    tempfile::Builder::new()
        .permissions(template)
        .tempdir()
        .unwrap()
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

fn with_zero_ledger(mut configuration: String) -> String {
    let targets = if configuration.contains("[gateway.mock]") {
        "['legacy']"
    } else {
        "['openai','anthropic','ollama']"
    };
    configuration.push_str(&format!("\n[ledger]\npath='ledger.sqlite3'\ninstance_limit_micro=1000000\nkey_limit_micro=1000000\nacquire_ms=1500\noperation_ms=2500\nzero_cost_targets={targets}\n"));
    configuration
}

impl Gateway {
    async fn start(settings: &str) -> Self {
        let mock = listener().await;
        let endpoint = format!("http://{}/v1/chat/completions", mock.local_addr().unwrap());
        Self::launch(mock, None, |address, gateway_token| {
            format!(
                "{}{settings}",
                configuration(address, &endpoint, gateway_token)
            )
        })
        .await
    }

    async fn launch(
        mock: TcpListener,
        anthropic_token: Option<&str>,
        configure: impl FnOnce(SocketAddr, &str) -> String,
    ) -> Self {
        let address_reservation = listener().await;
        let address = address_reservation.local_addr().unwrap();
        let gateway_token = token("wb_dev_");
        let mock_token = token("wb_mock_");
        let directory = private_directory();
        let path = directory.path().join("gateway.toml");
        let configuration = configure(address, &gateway_token);
        let configuration = if configuration.contains("[ledger]") {
            configuration
        } else {
            with_zero_ledger(configuration)
        };
        std::fs::write(&path, configuration).unwrap();
        let imported = executable()
            .args(["keys", "--config"])
            .arg(&path)
            .arg("import")
            .output()
            .await
            .unwrap();
        assert!(
            imported.status.success(),
            "{}",
            String::from_utf8_lossy(&imported.stderr)
        );
        drop(address_reservation);
        let (child, stdout) = Self::spawn(&path, address, &mock_token, anthropic_token).await;
        let client = Client::builder().no_proxy().timeout(WAIT).build().unwrap();
        Self {
            address,
            child,
            stdout,
            directory,
            anthropic_token: anthropic_token.map(str::to_owned),
            gateway_token,
            mock_token,
            mock,
            client,
        }
    }

    async fn spawn(
        path: &std::path::Path,
        address: SocketAddr,
        mock_token: &str,
        anthropic_token: Option<&str>,
    ) -> (Child, BufReader<ChildStdout>) {
        let mut command = executable();
        command
            .arg("serve")
            .arg("--config")
            .arg(path)
            .env("WB_TEST_MOCK_TOKEN", mock_token)
            .env("WB_TEST_OPS_TOKEN", ops_token())
            .env(
                "OTEL_EXPORTER_OTLP_HEADERS",
                "authorization=TEST_SENTINEL_AMBIENT_OTLP_61,x-test-inherited=yes",
            )
            .env("TOKIO_WORKER_THREADS", "2");
        if let Some(token) = anthropic_token {
            command.env("WB_TEST_ANTHROPIC_TOKEN", token);
        }
        // Any accidental use of an inherited proxy sends the request to a closed
        // port on this fixture's own listener, rather than to the mock.
        let proxy = format!("http://{address}");
        for name in ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"] {
            command.env(name, &proxy);
        }
        command.env("NO_PROXY", "").env("no_proxy", "");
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
        (child, stdout)
    }

    fn config_path(&self) -> std::path::PathBuf {
        self.directory.path().join("gateway.toml")
    }

    async fn restart(&mut self) {
        let (child, stdout) = Self::spawn(
            &self.config_path(),
            self.address,
            &self.mock_token,
            self.anthropic_token.as_deref(),
        )
        .await;
        self.child = child;
        self.stdout = stdout;
    }

    async fn database(&self) -> sqlx::SqliteConnection {
        use sqlx::ConnectOptions;
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(self.directory.path().join("ledger.sqlite3"))
            .busy_timeout(Duration::from_secs(2))
            .connect()
            .await
            .unwrap()
    }

    async fn attempts(&self) -> Vec<AttemptRow> {
        sqlx::query_as(
            "SELECT request_id, ordinal, key_id, target, provider, model, state,              reserved_micro, charge_micro, evidence_kind, evidence FROM attempts ORDER BY rowid",
        ).fetch_all(&mut self.database().await).await.unwrap()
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
        let (stream, headers, body) = read_mock(&self.mock).await;
        assert!(headers.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
        assert!(
            headers
                .lines()
                .any(|line| line == format!("authorization: Bearer {}", self.mock_token))
        );
        assert!(!headers.contains(&self.gateway_token));
        assert!(!headers.contains("x-test-client-header:"));
        (stream, body)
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

async fn read_mock(listener: &TcpListener) -> (TcpStream, String, Value) {
    let (socket, headers, body) = read_http(listener).await;
    (socket, headers, serde_json::from_slice(&body).unwrap())
}

async fn read_http(listener: &TcpListener) -> (TcpStream, String, Vec<u8>) {
    let (stream, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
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
    (stream.into_inner(), headers, body)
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
    let rows = server.attempts().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, "dispatched");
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
    // Accepted mock sockets inherit this send buffer. Otherwise Linux can
    // queue several MiB on the fixture socket alone, concealing backpressure.
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_send_buffer_size(8192).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let mock = socket.listen(1).unwrap();
    let endpoint = format!("http://{}/v1/chat/completions", mock.local_addr().unwrap());
    let server = Gateway::launch(mock, None, |address, key| {
        format!("{}[gateway.limits]\nrequests=1\nresponse_bytes=8388608\nframe_bytes=16384\n\
            [gateway.timeouts]\nconnect_ms=100\nupstream_header_ms=300\nfirst_event_ms=300\nidle_ms=1600\nattempt_ms=1600\nrequest_ms=1600\n",
            configuration(address, &endpoint, key))
    }).await;
    let mut client = raw_chat(&server, true).await;
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    wire_chunk(&mut upstream, TEXT).await.unwrap();
    assert!(raw_headers(&mut client).await.starts_with("HTTP/1.1 200"));
    let content = "a".repeat(10_000);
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
    let result = timeout(Duration::from_millis(450), writing).await;
    assert!(
        result.is_err(),
        "writing must stall with the downstream client unread, got {result:?}"
    );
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
    timeout(Duration::from_secs(2), assert_socket_closed(&mut upstream))
        .await
        .expect("the attempt deadline closes the backpressured upstream");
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
    let rows = server.attempts().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, "dispatched");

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
    let directory = private_directory();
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
        with_zero_ledger(configuration(
            "127.0.0.1:8080".parse().unwrap(),
            &endpoint,
            &gateway_token,
        )),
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

struct RoutedOptions<'a> {
    open_attempts: u8,
    open_concurrency: usize,
    threshold: usize,
    cooldown_ms: u64,
    retry_ms: u64,
    max_delay_ms: u64,
    key_burst: u32,
    key_rate: u32,
    key_concurrency: usize,
    extra: &'a str,
}

impl Default for RoutedOptions<'_> {
    fn default() -> Self {
        Self {
            open_attempts: 2,
            open_concurrency: 4,
            threshold: 5,
            cooldown_ms: 1000,
            retry_ms: 35,
            max_delay_ms: 1200,
            key_burst: 1000,
            key_rate: 1000,
            key_concurrency: 8,
            extra: "",
        }
    }
}

struct Routed {
    gateway: Gateway,
    anthropic: TcpListener,
    ollama: TcpListener,
    anthropic_token: String,
}

impl Routed {
    async fn start(options: RoutedOptions<'_>) -> Self {
        let open = listener().await;
        let anthropic = listener().await;
        let ollama = listener().await;
        let addresses = [
            open.local_addr().unwrap(),
            anthropic.local_addr().unwrap(),
            ollama.local_addr().unwrap(),
        ];
        let anthropic_token = token("wb_anthropic_");
        let gateway=Gateway::launch(open,Some(&anthropic_token), |address, key| {
            let [open,anthropic,ollama]=addresses;
            format!("version=1\nlistener='{address}'\n
                [gateway.routing]
                max_attempts=4
                initial_delay_ms={}
                max_delay_ms={}
                [gateway.targets.openai]
                kind='openai'
                endpoint='http://{open}/v1/chat/completions'
                credential_env='WB_TEST_MOCK_TOKEN'
                attempts={}
                concurrency={}
                [gateway.targets.openai.breaker]
                window=10
                threshold={}
                cooldown_ms={}
                [gateway.targets.anthropic]
                kind='anthropic'
                endpoint='http://{anthropic}/v1/messages'
                credential_env='WB_TEST_ANTHROPIC_TOKEN'
                [gateway.targets.ollama]
                kind='ollama'
                endpoint='http://{ollama}/api/chat'
                [gateway.models.a-chat]
                routes=[{{target='openai',model='mock-a'}},{{target='anthropic',model='mock-anth'}},{{target='ollama',model='mock-ollama'}}]
                max_output_tokens=24
                max_input_bytes=128
                [gateway.models.open-only]
                routes=[{{target='openai',model='mock-open'}}]
                [gateway.models.anth-only]
                routes=[{{target='anthropic',model='mock-anth'}}]
                [gateway.models.ollama-only]
                routes=[{{target='ollama',model='mock-ollama'}}]
                [gateway.keys.dev]
                sha256='{}'
                aliases=['a-chat','anth-only','ollama-only','open-only']
                burst={}
                rate_per_second={}
                concurrency={}
                {}
            ",options.retry_ms,options.max_delay_ms,options.open_attempts,options.open_concurrency,
              options.threshold,options.cooldown_ms,digest(key),options.key_burst,options.key_rate,
              options.key_concurrency,options.extra)
        }).await;
        Self {
            gateway,
            anthropic,
            ollama,
            anthropic_token,
        }
    }

    fn call(&self, value: Value) -> tokio::task::JoinHandle<Result<Response, reqwest::Error>> {
        tokio::spawn(self.gateway.chat(value).send())
    }

    async fn anth(&self) -> (TcpStream, Value) {
        let (socket, headers, body) = read_mock(&self.anthropic).await;
        assert!(headers.starts_with("POST /v1/messages HTTP/1.1\r\n"));
        assert!(
            headers
                .lines()
                .any(|line| line == "anthropic-version: 2023-06-01")
        );
        assert!(
            headers
                .lines()
                .any(|line| line == format!("x-api-key: {}", self.anthropic_token))
        );
        assert!(!headers.contains("authorization:"));
        assert!(!headers.contains(&self.gateway.gateway_token));
        (socket, body)
    }

    async fn ollama(&self) -> (TcpStream, Value) {
        let (socket, headers, body) = read_mock(&self.ollama).await;
        assert!(headers.starts_with("POST /api/chat HTTP/1.1\r\n"));
        assert!(!headers.contains("authorization:"));
        assert!(!headers.contains("x-api-key:"));
        assert!(!headers.contains(&self.gateway.gateway_token));
        (socket, body)
    }

    async fn no_more(&self) {
        let attempt = async {
            tokio::select! {
                result=self.gateway.mock.accept()=>result,
                result=self.anthropic.accept()=>result,
                result=self.ollama.accept()=>result,
            }
        };
        assert!(
            timeout(Duration::from_millis(75), attempt).await.is_err(),
            "unexpected additional upstream dispatch"
        );
    }
}

fn routed_input(model: &str, stream: bool) -> Value {
    let mut input = chat_input(stream);
    input["model"] = json!(model);
    input
}

async fn send_open(socket: &mut TcpStream) {
    http_reply(
        socket,
        "200 OK",
        "application/json",
        upstream_completion(Some(usage())).to_string().as_bytes(),
    )
    .await;
}

async fn send_anth(socket: &mut TcpStream) {
    http_reply(socket,"200 OK","application/json",br#"{"role":"assistant","content":[{"type":"text","text":"anthropic reply"}],"stop_reason":"end_turn","usage":{"input_tokens":2,"cache_read_input_tokens":3,"cache_creation_input_tokens":4,"output_tokens":7}}"#).await;
}

async fn assert_completion(response: Response, model: &str, text: &str) -> Value {
    assert_eq!(response.status(), StatusCode::OK);
    let id = request_id(&response);
    let value: Value = response.json().await.unwrap();
    assert_eq!(value["id"], format!("chatcmpl-{id}"));
    assert_eq!(value["model"], model);
    assert_eq!(value["choices"][0]["message"]["content"], text);
    value
}

async fn anth_event(socket: &mut TcpStream, event: Value) {
    wire_chunk(
        socket,
        format!(
            "event: {}\ndata: {event}\n\n",
            event["type"].as_str().unwrap()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
}

async fn finish_anth(socket: &mut TcpStream) {
    for event in [
        json!({"type":"ping"}),
        json!({"type":"message_start","message":{"role":"assistant","content":[],"usage":{"input_tokens":2,"cache_read_input_tokens":3,"cache_creation_input_tokens":4,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"anthropic reply"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":4}}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":7}}),
        json!({"type":"message_stop"}),
    ] {
        anth_event(socket, event).await;
    }
}

async fn stream_body(response: Response, expected_model: &str) -> Vec<Value> {
    assert_eq!(response.status(), StatusCode::OK);
    let id = request_id(&response);
    let body = response.text().await.unwrap();
    assert!(body.ends_with("data: [DONE]\n\n"));
    let chunks = body
        .split("\n\n")
        .filter_map(|part| {
            let data = part.strip_prefix("data: ")?;
            (data != "[DONE]").then(|| serde_json::from_str::<Value>(data).unwrap())
        })
        .collect::<Vec<_>>();
    for chunk in &chunks {
        assert_eq!(chunk["id"], format!("chatcmpl-{id}"));
        assert_eq!(chunk["model"], expected_model);
    }
    chunks
}

#[tokio::test]
async fn m2_primary_success_contacts_only_openai() {
    let fixture = Routed::start(Default::default()).await;
    let call = fixture.call(routed_input("a-chat", false));
    let (mut socket, request) = fixture.gateway.upstream().await;
    assert_eq!(request["model"], "mock-a");
    assert_eq!(request["max_tokens"], 24);
    send_open(&mut socket).await;
    assert_completion(call.await.unwrap().unwrap(), "a-chat", "local reply").await;
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_anthropic_ollama_translation_and_normalization_in_both_modes() {
    let fixture = Routed::start(Default::default()).await;
    for streaming in [false, true] {
        let mut input = routed_input("anth-only", streaming);
        input["messages"] = json!([{"role":"system","content":"first"},{"role":"system","content":"second"},{"role":"user","content":"test"}]);
        input["max_tokens"] = json!(18);
        let call = fixture.call(input);
        let (mut socket, request) = fixture.anth().await;
        assert_eq!(request["model"], "mock-anth");
        assert_eq!(request["stream"], streaming);
        assert_eq!(request["max_tokens"], 18);
        assert_eq!(
            request["system"],
            json!([{"type":"text","text":"first"},{"type":"text","text":"second"}])
        );
        assert_eq!(
            request["messages"],
            json!([{"role":"user","content":"test"}])
        );
        if streaming {
            sse_start(&mut socket).await;
            finish_anth(&mut socket).await;
            let chunks = stream_body(call.await.unwrap().unwrap(), "anth-only").await;
            assert_eq!(
                chunks[0]["choices"][0]["delta"]["content"],
                "anthropic reply"
            );
            assert_eq!(chunks[1]["choices"][0]["finish_reason"], "stop");
            assert_eq!(
                chunks[2]["usage"],
                json!({"prompt_tokens":9,"completion_tokens":7,"total_tokens":16})
            );
        } else {
            send_anth(&mut socket).await;
            let value =
                assert_completion(call.await.unwrap().unwrap(), "anth-only", "anthropic reply")
                    .await;
            assert_eq!(value["usage"]["total_tokens"], 16);
        }
    }
    for streaming in [false, true] {
        let mut input = routed_input("ollama-only", streaming);
        input["max_tokens"] = json!(19);
        let call = fixture.call(input);
        let (mut socket, request) = fixture.ollama().await;
        assert_eq!(request["model"], "mock-ollama");
        assert_eq!(request["stream"], streaming);
        assert_eq!(request["think"], false);
        assert_eq!(request["options"]["num_predict"], 19);
        if streaming {
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await.unwrap();
            wire_chunk(
                &mut socket,
                b"\r\n{\"message\":{\"role\":\"assistant\",\"content\":\"caf\xc3",
            )
            .await
            .unwrap();
            wire_chunk(&mut socket,b"\xa9\"},\"done\":false}\r\n{\"done\":true,\"done_reason\":\"length\",\"prompt_eval_count\":8,\"eval_count\":9}\n").await.unwrap();
            let chunks = stream_body(call.await.unwrap().unwrap(), "ollama-only").await;
            assert_eq!(chunks[0]["choices"][0]["delta"]["content"], "café");
            assert_eq!(chunks[1]["choices"][0]["finish_reason"], "length");
            assert_eq!(chunks[2]["usage"]["total_tokens"], 17);
        } else {
            http_reply(&mut socket,"200 OK","application/json",br#"{"message":{"role":"assistant","content":"ollama reply"},"done":true,"done_reason":"stop","prompt_eval_count":8,"eval_count":9}"#).await;
            let value =
                assert_completion(call.await.unwrap().unwrap(), "ollama-only", "ollama reply")
                    .await;
            assert_eq!(value["usage"]["total_tokens"], 17);
        }
    }
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_incompatible_input_output_and_alias_size_fail_before_any_dispatch() {
    let fixture = Routed::start(Default::default()).await;
    for input in [
        json!({"model":"a-chat","messages":[{"role":"user","content":"test"},{"role":"assistant","content":"prefill"}]}),
        json!({"model":"a-chat","messages":[{"role":"user","content":"x".repeat(129)}]}),
        json!({"model":"a-chat","messages":[{"role":"user","content":"test"}],"max_tokens":25}),
    ] {
        assert_error(
            fixture.call(input).await.unwrap().unwrap(),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        )
        .await;
    }
    fixture.no_more().await;
}

async fn throttle(socket: &mut TcpStream) {
    socket.write_all(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
}

#[tokio::test]
async fn m2_retry_after_retries_primary_once_and_keeps_fallback_idle() {
    let fixture = Routed::start(Default::default()).await;
    let call = fixture.call(routed_input("a-chat", false));
    let (mut socket, _) = fixture.gateway.upstream().await;
    let started = Instant::now();
    throttle(&mut socket).await;
    assert_socket_closed(&mut socket).await;
    let (mut retry, _) = fixture.gateway.upstream().await;
    assert!(started.elapsed() >= Duration::from_secs(1));
    send_open(&mut retry).await;
    assert_completion(call.await.unwrap().unwrap(), "a-chat", "local reply").await;
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_exhausted_primary_retries_fall_back_in_order() {
    let fixture = Routed::start(Default::default()).await;
    let call = fixture.call(routed_input("a-chat", false));
    for _ in 0..2 {
        let (mut socket, _) = fixture.gateway.upstream().await;
        http_reply(
            &mut socket,
            "503 Service Unavailable",
            "application/json",
            PROVIDER_DIAGNOSTIC.as_bytes(),
        )
        .await;
        assert_socket_closed(&mut socket).await;
    }
    let (mut secondary, _) = fixture.anth().await;
    send_anth(&mut secondary).await;
    assert_completion(call.await.unwrap().unwrap(), "a-chat", "anthropic reply").await;
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_precommit_sse_failure_falls_back_but_postcommit_failure_never_does() {
    let fixture = Routed::start(Default::default()).await;
    let call = fixture.call(routed_input("a-chat", true));
    let (mut first, _) = fixture.gateway.upstream().await;
    sse_start(&mut first).await;
    wire_chunk(&mut first, b"data: {broken}\n\n").await.unwrap();
    let (mut next, _) = fixture.anth().await;
    assert_socket_closed(&mut first).await;
    sse_start(&mut next).await;
    finish_anth(&mut next).await;
    assert_eq!(
        stream_body(call.await.unwrap().unwrap(), "a-chat").await[0]["choices"][0]["delta"]["content"],
        "anthropic reply"
    );
    fixture.no_more().await;

    let call = fixture.call(routed_input("a-chat", true));
    let (mut first, _) = fixture.gateway.upstream().await;
    sse_start(&mut first).await;
    wire_chunk(&mut first, TEXT).await.unwrap();
    let mut response = call.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let first_chunk = response.chunk().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&first_chunk).contains("hello"));
    wire_chunk(&mut first, b"data: {broken}\n\n").await.unwrap();
    assert!(response.chunk().await.is_err());
    assert_socket_closed(&mut first).await;
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_all_unavailable_stops_with_sanitized_last_failure_and_exact_dispatches() {
    let fixture = Routed::start(Default::default()).await;
    let call = fixture.call(routed_input("a-chat", false));
    for _ in 0..2 {
        let (mut socket, _) = fixture.gateway.upstream().await;
        http_reply(
            &mut socket,
            "500 Internal Server Error",
            "application/json",
            PROVIDER_DIAGNOSTIC.as_bytes(),
        )
        .await;
    }
    let (mut secondary, _) = fixture.anth().await;
    http_reply(
        &mut secondary,
        "401 Unauthorized",
        "application/json",
        PROVIDER_DIAGNOSTIC.as_bytes(),
    )
    .await;
    let (mut last, _) = fixture.ollama().await;
    http_reply(
        &mut last,
        "400 Bad Request",
        "application/json",
        PROVIDER_DIAGNOSTIC.as_bytes(),
    )
    .await;
    assert_error(
        call.await.unwrap().unwrap(),
        StatusCode::BAD_GATEWAY,
        "upstream_response",
    )
    .await;
    fixture.no_more().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn m2_breaker_skips_open_targets_and_allows_one_concurrent_probe() {
    let fixture = Routed::start(RoutedOptions {
        threshold: 1,
        open_attempts: 1,
        cooldown_ms: 700,
        ..Default::default()
    })
    .await;
    let failing = fixture.call(routed_input("open-only", false));
    let (mut first, _) = fixture.gateway.upstream().await;
    http_reply(
        &mut first,
        "503 Service Unavailable",
        "application/json",
        b"",
    )
    .await;
    assert_error(
        failing.await.unwrap().unwrap(),
        StatusCode::SERVICE_UNAVAILABLE,
        "upstream_unavailable",
    )
    .await;
    let opened = Instant::now();

    let call = fixture.call(routed_input("a-chat", false));
    let (mut secondary, _) = fixture.anth().await;
    send_anth(&mut secondary).await;
    assert_completion(call.await.unwrap().unwrap(), "a-chat", "anthropic reply").await;
    fixture.no_more().await;

    tokio::time::sleep_until(opened + Duration::from_millis(700)).await;
    let calls = (0..4)
        .map(|_| fixture.call(routed_input("a-chat", false)))
        .collect::<Vec<_>>();
    let (mut probe, _) = fixture.gateway.upstream().await;
    for _ in 0..3 {
        let (mut fallback, _) = fixture.anth().await;
        send_anth(&mut fallback).await;
    }
    fixture.no_more().await;
    send_open(&mut probe).await;
    let mut primary = 0;
    let mut secondary = 0;
    for call in calls {
        let body: Value = call.await.unwrap().unwrap().json().await.unwrap();
        match body["choices"][0]["message"]["content"].as_str().unwrap() {
            "local reply" => primary += 1,
            "anthropic reply" => secondary += 1,
            _ => panic!("unexpected completion"),
        }
    }
    assert_eq!((primary, secondary), (1, 3));
    let recovery = fixture.call(routed_input("a-chat", false));
    let (mut socket, _) = fixture.gateway.upstream().await;
    send_open(&mut socket).await;
    assert_completion(recovery.await.unwrap().unwrap(), "a-chat", "local reply").await;
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_stale_inflight_outcome_cannot_reopen_recovered_generation() {
    let fixture = Routed::start(RoutedOptions {
        threshold: 1,
        open_attempts: 1,
        cooldown_ms: 120,
        ..Default::default()
    })
    .await;
    let stale = fixture.call(routed_input("open-only", false));
    let (mut old, _) = fixture.gateway.upstream().await;
    let opener = fixture.call(routed_input("open-only", false));
    let (mut socket, _) = fixture.gateway.upstream().await;
    http_reply(
        &mut socket,
        "503 Service Unavailable",
        "application/json",
        b"",
    )
    .await;
    assert_eq!(
        opener.await.unwrap().unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let opened = Instant::now();
    tokio::time::sleep_until(opened + Duration::from_millis(120)).await;
    let recovery = fixture.call(routed_input("open-only", false));
    let (mut probe, _) = fixture.gateway.upstream().await;
    send_open(&mut probe).await;
    assert_completion(recovery.await.unwrap().unwrap(), "open-only", "local reply").await;
    http_reply(&mut old, "503 Service Unavailable", "application/json", b"").await;
    assert_eq!(
        stale.await.unwrap().unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let verify = fixture.call(routed_input("open-only", false));
    let (mut socket, _) = fixture.gateway.upstream().await;
    send_open(&mut socket).await;
    assert_completion(verify.await.unwrap().unwrap(), "open-only", "local reply").await;
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_disconnect_during_retry_delay_starts_no_retry_or_fallback() {
    let fixture = Routed::start(Default::default()).await;
    let client = raw_chat(&fixture.gateway, false).await;
    let (mut socket, _) = fixture.gateway.upstream().await;
    throttle(&mut socket).await;
    assert_socket_closed(&mut socket).await;
    timeout(WAIT, async {
        loop {
            let rows = fixture.gateway.attempts().await;
            if rows.len() == 1 && rows[0].state == "uncertain" {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(client);
    assert!(
        timeout(Duration::from_millis(1150), fixture.gateway.mock.accept())
            .await
            .is_err()
    );
    fixture.no_more().await;
    let rows = fixture.gateway.attempts().await;
    assert_eq!(rows.len(), 1);
    assert_eq!((&*rows[0].state, rows[0].ordinal), ("uncertain", 1));
}

#[tokio::test]
async fn m2_per_key_rate_is_charged_once_and_shared_with_discovery() {
    let fixture = Routed::start(RoutedOptions {
        key_burst: 1,
        key_rate: 1,
        ..Default::default()
    })
    .await;
    let bad = fixture
        .call(routed_input("unknown", false))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bad.status(), StatusCode::NOT_FOUND);
    let call = fixture.call(routed_input("a-chat", false));
    let (mut first, _) = fixture.gateway.upstream().await;
    http_reply(
        &mut first,
        "503 Service Unavailable",
        "application/json",
        b"",
    )
    .await;
    let (mut retry, _) = fixture.gateway.upstream().await;
    send_open(&mut retry).await;
    assert_completion(call.await.unwrap().unwrap(), "a-chat", "local reply").await;
    let denied = fixture
        .gateway
        .models()
        .bearer_auth(&fixture.gateway.gateway_token)
        .send()
        .await
        .unwrap();
    assert_eq!(denied.headers()["retry-after"], "1");
    assert_error(
        denied,
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limit_exhausted",
    )
    .await;
    assert_error(
        fixture
            .call(routed_input("a-chat", false))
            .await
            .unwrap()
            .unwrap(),
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limit_exhausted",
    )
    .await;
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_per_key_concurrency_retains_request_and_target_permit_until_disconnect() {
    let fixture = Routed::start(RoutedOptions {
        key_concurrency: 1,
        open_concurrency: 1,
        ..Default::default()
    })
    .await;
    let mut client = raw_chat(&fixture.gateway, false).await;
    let (mut first, _) = fixture.gateway.upstream().await;
    sse_start(&mut first).await;
    wire_chunk(&mut first, TEXT).await.unwrap();
    assert!(raw_headers(&mut client).await.starts_with("HTTP/1.1 200"));
    assert_error(
        fixture
            .call(routed_input("a-chat", false))
            .await
            .unwrap()
            .unwrap(),
        StatusCode::TOO_MANY_REQUESTS,
        "key_capacity_exhausted",
    )
    .await;
    fixture.no_more().await;
    drop(client);
    assert_socket_closed(&mut first).await;
    timeout(WAIT, async {
        loop {
            let response = fixture
                .gateway
                .models()
                .bearer_auth(&fixture.gateway.gateway_token)
                .send()
                .await
                .unwrap();
            if response.status() == StatusCode::OK {
                break;
            }
            assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let call = fixture.call(routed_input("a-chat", false));
    let (mut socket, _) = fixture.gateway.upstream().await;
    send_open(&mut socket).await;
    assert_completion(call.await.unwrap().unwrap(), "a-chat", "local reply").await;
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_saturated_target_is_skipped_while_stream_retains_it() {
    let fixture = Routed::start(RoutedOptions {
        open_concurrency: 1,
        ..Default::default()
    })
    .await;
    let first = fixture.call(routed_input("a-chat", true));
    let (mut primary, _) = fixture.gateway.upstream().await;
    sse_start(&mut primary).await;
    wire_chunk(&mut primary, TEXT).await.unwrap();
    let mut response = first.await.unwrap().unwrap();
    assert!(response.chunk().await.unwrap().is_some());

    let next = fixture.call(routed_input("a-chat", false));
    let (mut secondary, _) = fixture.anth().await;
    send_anth(&mut secondary).await;
    assert_completion(next.await.unwrap().unwrap(), "a-chat", "anthropic reply").await;
    fixture.no_more().await;
    wire_chunk(&mut primary, FINISH).await.unwrap();
    wire_chunk(&mut primary, DONE).await.unwrap();
    assert!(response.text().await.unwrap().ends_with("data: [DONE]\n\n"));
}

#[tokio::test]
async fn m2_request_deadline_applies_across_retry_and_prevents_further_dispatch() {
    // Leave room for two fsyncs per attempt on CI's filesystem. The
    // backoff still makes the request deadline earlier than the retry's
    // header or attempt deadline.
    let fixture = Routed::start(RoutedOptions {
        retry_ms: 350,
        max_delay_ms: 500,
        extra: "[gateway.timeouts]\nconnect_ms=1000\nupstream_header_ms=1700\nfirst_event_ms=1700\nidle_ms=1700\nattempt_ms=1800\nrequest_ms=1950",
        ..Default::default()
    })
    .await;
    let call = fixture.call(routed_input("a-chat", false));
    let (mut first, _) = fixture.gateway.upstream().await;
    http_reply(
        &mut first,
        "503 Service Unavailable",
        "application/json",
        b"",
    )
    .await;
    let (mut retry, _) = fixture.gateway.upstream().await;
    assert_socket_closed(&mut retry).await;
    match call.await.unwrap() {
        Ok(response) => {
            assert_error(response, StatusCode::GATEWAY_TIMEOUT, "upstream_timeout").await
        }
        Err(error) => assert!(
            error.is_request(),
            "request watchdog closes the socket at the same deadline"
        ),
    }
    fixture.no_more().await;
    let rows = fixture.gateway.attempts().await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].request_id, rows[1].request_id);
    assert_eq!((rows[0].ordinal, rows[1].ordinal), (1, 2));
}

#[cfg(unix)]
#[tokio::test]
async fn m2_shutdown_interrupts_retry_delay_without_further_dispatch() {
    let mut fixture = Routed::start(RoutedOptions {
        extra: "[gateway.timeouts]\nshutdown_ms=400",
        ..Default::default()
    })
    .await;
    let call = fixture.call(routed_input("a-chat", false));
    let (mut socket, _) = fixture.gateway.upstream().await;
    throttle(&mut socket).await;
    assert_socket_closed(&mut socket).await;
    let started = Instant::now();
    fixture.gateway.terminate().await;
    let exit = timeout(Duration::from_millis(800), fixture.gateway.child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.success() && started.elapsed() < Duration::from_millis(800));
    if let Ok(response) = call.await.unwrap() {
        assert_error(
            response,
            StatusCode::SERVICE_UNAVAILABLE,
            "upstream_unavailable",
        )
        .await;
    }
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_anthropic_error_event_falls_back_to_ollama_without_exposing_error_text() {
    let fixture = Routed::start(RoutedOptions {
        open_attempts: 1,
        ..Default::default()
    })
    .await;
    let call = fixture.call(routed_input("a-chat", true));
    let (mut primary, _) = fixture.gateway.upstream().await;
    http_reply(
        &mut primary,
        "401 Unauthorized",
        "application/json",
        PROVIDER_DIAGNOSTIC.as_bytes(),
    )
    .await;
    let (mut secondary, _) = fixture.anth().await;
    sse_start(&mut secondary).await;
    anth_event(
        &mut secondary,
        json!({"type":"error","error":{"type":"overloaded_error","message":PROVIDER_DIAGNOSTIC}}),
    )
    .await;
    let (mut socket, _) = fixture.ollama().await;
    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await.unwrap();
    wire_chunk(&mut socket,br#"{"message":{"role":"assistant","content":"ollama final"},"done":true,"done_reason":"stop"}"#).await.unwrap();
    wire_chunk(&mut socket, b"\n").await.unwrap();
    let chunks = stream_body(call.await.unwrap().unwrap(), "a-chat").await;
    assert_eq!(chunks[0]["choices"][0]["delta"]["content"], "ollama final");
    assert!(
        chunks
            .iter()
            .all(|chunk| !chunk.to_string().contains(PROVIDER_DIAGNOSTIC))
    );
    fixture.no_more().await;
}

#[tokio::test]
async fn m2_ollama_eof_without_done_fails_committed_stream() {
    let fixture = Routed::start(Default::default()).await;
    let call = fixture.call(routed_input("ollama-only", true));
    let (mut socket, _) = fixture.ollama().await;
    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await.unwrap();
    wire_chunk(
        &mut socket,
        b"{\"message\":{\"role\":\"assistant\",\"content\":\"text\"},\"done\":false}\n",
    )
    .await
    .unwrap();
    let mut response = call.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(String::from_utf8_lossy(&response.chunk().await.unwrap().unwrap()).contains("text"));
    sse_end(&mut socket).await;
    assert!(response.chunk().await.is_err());
    fixture.no_more().await;
}

#[derive(sqlx::FromRow)]
struct AttemptRow {
    request_id: String,
    ordinal: i64,
    key_id: String,
    target: String,
    provider: String,
    model: String,
    state: String,
    reserved_micro: i64,
    charge_micro: Option<i64>,
    evidence_kind: String,
    evidence: Option<String>,
}

fn priced_legacy(limit: u32) -> String {
    let mut configuration = format!(
        "[gateway.limits]\nmax_output_tokens=10\n\
         [ledger]\npath='ledger.sqlite3'\ninstance_limit_micro={limit}\nkey_limit_micro={limit}\nacquire_ms=1500\n"
    );
    for model in ["mock-a", "mock-z", "mock-restricted"] {
        writeln!(
            configuration,
            "[ledger.pricing.legacy.{model}]\nrevision='test-v1'\ninput_per_million=0\noutput_per_million=1000000\ninput_tokens_per_byte=1\ninput_overhead_tokens=0"
        ).unwrap();
    }
    configuration
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn m3_accounted_concurrent_admission_denies_without_dispatch() {
    let server = Gateway::start(&priced_legacy(10)).await;
    let first = tokio::spawn(server.chat(chat_input(false)).send());
    let (mut upstream, _) = server.upstream().await;
    let rows = server.attempts().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (&*rows[0].state, rows[0].reserved_micro),
        ("dispatched", 10)
    );
    assert_error(
        server.chat(chat_input(false)).send().await.unwrap(),
        StatusCode::FORBIDDEN,
        "budget_exceeded",
    )
    .await;
    server.no_upstream_request().await;
    send_open(&mut upstream).await;
    let response = first.await.unwrap().unwrap();
    let request = request_id(&response);
    assert_completion(response, "a-chat", "local reply").await;
    let rows = server.attempts().await;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(
        (&*row.request_id, row.ordinal, &*row.key_id),
        (&*request, 1, "dev")
    );
    assert_eq!(
        (&*row.target, &*row.provider, &*row.model),
        ("legacy", "openai", "mock-a")
    );
    assert_eq!(
        (&*row.state, row.charge_micro, &*row.evidence_kind),
        ("settled", Some(3), "reported")
    );
}

#[tokio::test]
async fn m3_retry_and_fallback_have_distinct_durable_attempts_and_native_usage() {
    let fixture = Routed::start(RoutedOptions {
        extra: "
          [ledger]
          path='ledger.sqlite3'
          instance_limit_micro=10000
          key_limit_micro=10000
          zero_cost_targets=['openai']
          [ledger.pricing.anthropic.mock-anth]
          revision='anth-v1'
          input_per_million=1000000
          output_per_million=2000000
          cache_read_per_million=3000000
          cache_write_per_million=4000000
          input_tokens_per_byte=1
          input_overhead_tokens=0
          [ledger.pricing.ollama.mock-ollama]
          revision='ollama-v1'
          input_per_million=1000000
          output_per_million=2000000
          input_tokens_per_byte=1
          input_overhead_tokens=0
        ",
        ..Default::default()
    })
    .await;
    let call = fixture.call(routed_input("a-chat", false));
    for _ in 0..2 {
        let (mut socket, _) = fixture.gateway.upstream().await;
        http_reply(
            &mut socket,
            "500 Internal Server Error",
            "application/json",
            PROVIDER_DIAGNOSTIC.as_bytes(),
        )
        .await;
    }
    let (mut next, _) = fixture.anth().await;
    send_anth(&mut next).await;
    let response = call.await.unwrap().unwrap();
    let id = request_id(&response);
    assert_completion(response, "a-chat", "anthropic reply").await;

    let call = fixture.call(routed_input("ollama-only", false));
    let (mut next, _) = fixture.ollama().await;
    http_reply(&mut next, "200 OK", "application/json", br#"{"message":{"role":"assistant","content":"ollama reply"},"done":true,"done_reason":"stop","prompt_eval_count":5,"eval_count":4}"#).await;
    assert_completion(call.await.unwrap().unwrap(), "ollama-only", "ollama reply").await;
    fixture.no_more().await;
    let rows = fixture.gateway.attempts().await;
    assert_eq!(rows.len(), 4);
    for (index, row) in rows[..3].iter().enumerate() {
        assert_eq!((&row.request_id, row.ordinal), (&id, (index + 1) as i64));
    }
    for row in &rows[..2] {
        assert_eq!(
            (&*row.target, &*row.state, row.charge_micro),
            ("openai", "uncertain", None)
        );
    }
    let evidence: Value = serde_json::from_str(rows[2].evidence.as_deref().unwrap()).unwrap();
    assert!(evidence.to_string().contains("cache"));
    assert_eq!(
        (&*rows[2].provider, rows[2].charge_micro),
        ("anthropic", Some(41))
    );
    assert_eq!(
        (&*rows[3].provider, rows[3].charge_micro),
        ("ollama", Some(13))
    );
}

#[tokio::test]
async fn m3_database_failure_before_dispatch_and_after_commit_fails_closed() {
    let server = Gateway::start(&priced_legacy(10)).await;
    let mut database = server.database().await;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut database)
        .await
        .unwrap();
    assert_error(
        server.chat(chat_input(false)).send().await.unwrap(),
        StatusCode::SERVICE_UNAVAILABLE,
        "ledger_unavailable",
    )
    .await;
    sqlx::query("ROLLBACK")
        .execute(&mut database)
        .await
        .unwrap();
    assert!(server.attempts().await.is_empty());
    server.no_upstream_request().await;

    let call = tokio::spawn(server.chat(chat_input(true)).send());
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    wire_chunk(&mut upstream, TEXT).await.unwrap();
    let mut response = call.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(String::from_utf8_lossy(&response.chunk().await.unwrap().unwrap()).contains("hello"));
    sqlx::query("CREATE TRIGGER deny_settlement BEFORE UPDATE OF state ON attempts WHEN NEW.state='settled' BEGIN SELECT RAISE(ABORT,'test settlement'); END")
        .execute(&mut database).await.unwrap();
    wire_chunk(&mut upstream, b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":3,\"total_tokens\":8}}\n\ndata: [DONE]\n\n").await.unwrap();
    assert!(
        response.chunk().await.is_err(),
        "failed settlement emitted a normal downstream frame"
    );
    let rows = server.attempts().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (
            &*rows[0].state,
            rows[0].reserved_micro,
            rows[0].charge_micro
        ),
        ("dispatched", 10, None)
    );
    server.no_upstream_request().await;
}

#[tokio::test]
async fn m3_real_gateway_crash_after_dispatch_stream_commit_and_settlement() {
    for stage in ["dispatch", "stream", "settled"] {
        let mut server = Gateway::start(&priced_legacy(10)).await;
        let streaming = stage == "stream";
        let call = tokio::spawn(server.chat(chat_input(streaming)).send());
        let (mut upstream, _) = server.upstream().await;
        let mut response = None;
        if streaming {
            sse_start(&mut upstream).await;
            wire_chunk(&mut upstream, TEXT).await.unwrap();
            let mut committed = call.await.unwrap().unwrap();
            assert_eq!(committed.status(), StatusCode::OK);
            assert!(committed.chunk().await.unwrap().is_some());
            response = Some(committed);
        } else if stage == "settled" {
            send_open(&mut upstream).await;
            assert_completion(call.await.unwrap().unwrap(), "a-chat", "local reply").await;
        }
        let before = server.attempts().await;
        assert_eq!(before.len(), 1);
        server.child.kill().await.unwrap();
        drop(response);
        drop(upstream);
        server.restart().await;
        let after = server.attempts().await;
        assert_eq!(after.len(), 1);
        assert_eq!(before[0].request_id, after[0].request_id);
        assert_eq!(
            (&*after[0].key_id, &*after[0].provider, &*after[0].model),
            ("dev", "openai", "mock-a")
        );
        if stage == "settled" {
            assert_eq!(
                (&*after[0].state, after[0].charge_micro),
                ("settled", Some(3))
            );
        } else {
            assert_eq!(
                (&*after[0].state, after[0].reserved_micro),
                ("uncertain", 10)
            );
        }
        assert_error(
            server.chat(chat_input(false)).send().await.unwrap(),
            StatusCode::FORBIDDEN,
            "budget_exceeded",
        )
        .await;
        server.no_upstream_request().await;
    }
}

#[tokio::test]
async fn m3_provisional_usage_survives_precommit_and_committed_stream_failures() {
    let fixture = Routed::start(Default::default()).await;
    let call = fixture.call(routed_input("a-chat", true));
    let (mut primary, _) = fixture.gateway.upstream().await;
    sse_start(&mut primary).await;
    let events = b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":3,\"total_tokens\":8}}\n\ndata: {broken}\n\n";
    wire_chunk(&mut primary, events).await.unwrap();
    let (mut fallback, _) = fixture.anth().await;
    sse_start(&mut fallback).await;
    finish_anth(&mut fallback).await;
    stream_body(call.await.unwrap().unwrap(), "a-chat").await;
    let call = fixture.call(routed_input("a-chat", true));
    let (mut primary, _) = fixture.gateway.upstream().await;
    sse_start(&mut primary).await;
    wire_chunk(&mut primary, TEXT).await.unwrap();
    let mut response = call.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.chunk().await.unwrap().is_some());
    wire_chunk(&mut primary, events).await.unwrap();
    assert!(response.chunk().await.is_err());
    fixture.no_more().await;
    let rows = fixture.gateway.attempts().await;
    assert_eq!(rows.len(), 3);
    for row in [&rows[0], &rows[2]] {
        assert_eq!(
            (&*row.target, &*row.state, &*row.evidence_kind),
            ("openai", "uncertain", "partial")
        );
        assert!(
            row.evidence
                .as_deref()
                .unwrap()
                .contains("\"prompt_tokens\":5")
        );
    }
    assert_eq!(
        (&*rows[1].target, &*rows[1].state),
        ("anthropic", "settled")
    );
}

#[tokio::test]
async fn m3_database_and_diagnostics_omit_secrets_and_revocation_blocks_dispatch() {
    let mut server = Gateway::start(&priced_legacy(30)).await;
    let call = tokio::spawn(server.chat(chat_input(false)).send());
    let (mut upstream, _) = server.upstream().await;
    let reply = upstream_completion(None)
        .to_string()
        .replace("local reply", PROVIDER_DIAGNOSTIC);
    http_reply(
        &mut upstream,
        "200 OK",
        "application/json",
        reply.as_bytes(),
    )
    .await;
    let response = call.await.unwrap().unwrap();
    assert!(
        assert_completion(response, "a-chat", PROVIDER_DIAGNOSTIC)
            .await
            .get("usage")
            .is_none()
    );
    let rows = server.attempts().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (
            &*rows[0].state,
            rows[0].reserved_micro,
            &*rows[0].evidence_kind
        ),
        ("uncertain", 10, "unknown")
    );
    server.terminate().await;
    assert!(
        timeout(WAIT, server.child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    let mut captured = Vec::new();
    server.stdout.read_to_end(&mut captured).await.unwrap();
    server
        .child
        .stderr
        .take()
        .unwrap()
        .read_to_end(&mut captured)
        .await
        .unwrap();
    for file in ["ledger.sqlite3", "ledger.sqlite3-wal", "ledger.sqlite3-shm"] {
        if let Ok(bytes) = std::fs::read(server.directory.path().join(file)) {
            captured.extend(bytes);
        }
    }
    for sentinel in [
        TEST_PROMPT,
        PROVIDER_DIAGNOSTIC,
        &server.gateway_token,
        &server.mock_token,
        "Authorization: Bearer",
    ] {
        assert!(
            !captured
                .windows(sentinel.len())
                .any(|window| window == sentinel.as_bytes())
        );
    }
    let revoked = executable()
        .args(["keys", "--config"])
        .arg(server.config_path())
        .args(["revoke", "--id", "dev"])
        .output()
        .await
        .unwrap();
    assert!(revoked.status.success());
    // Keep a second active key so serve can start and authenticate requests.
    let created = executable()
        .args(["keys", "--config"])
        .arg(server.config_path())
        .args(["create", "--id", "replacement", "--alias", "a-chat"])
        .output()
        .await
        .unwrap();
    assert!(created.status.success());
    let replacement = String::from_utf8(created.stdout).unwrap();
    server.restart().await;
    assert_eq!(
        server
            .chat(chat_input(false))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    server.no_upstream_request().await;
    assert_eq!(
        server
            .models()
            .bearer_auth(replacement.trim())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(server.attempts().await.len(), 1);
}

#[tokio::test]
async fn m3_disconnect_while_waiting_for_sqlite_writer_starts_no_network_work() {
    let settings = priced_legacy(10)
        .replace("max_output_tokens=10", "max_output_tokens=10\nrequests=1")
        .replace("[ledger]", "[ledger]\nbusy_ms=1500\noperation_ms=2000");
    let server = Gateway::start(&settings).await;
    let mut writer = server.database().await;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut writer)
        .await
        .unwrap();
    let client = raw_chat(&server, false).await;
    timeout(WAIT, async {
        loop {
            let status = server
                .models()
                .bearer_auth(&server.gateway_token)
                .send()
                .await
                .unwrap()
                .status();
            if status == StatusCode::SERVICE_UNAVAILABLE {
                break;
            }
            assert_eq!(status, StatusCode::OK);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(client);
    server.wait_for_capacity().await;
    sqlx::query("ROLLBACK").execute(&mut writer).await.unwrap();
    server.no_upstream_request().await;
    let rows = server.attempts().await;
    assert!(rows.len() <= 1 && rows.iter().all(|row| row.state == "reserved"));
}

fn ops_token() -> String {
    format!("wb_ops_{}", "ab7d".repeat(16))
}

async fn ops_config(format: &str, record_settings: &str) -> (SocketAddr, String) {
    let port = listener().await.local_addr().unwrap();
    (
        port,
        format!(
            "\n[telemetry]\nlogs='{format}'\nverbosity='debug'\n[telemetry.operations]\nlistener='{port}'\ncredential_env='WB_TEST_OPS_TOKEN'\nquery_ms=1000\n[telemetry.operations.records]\n{record_settings}\n"
        ),
    )
}

fn ops_get(server: &Gateway, address: SocketAddr, path: &str) -> reqwest::RequestBuilder {
    server
        .client
        .get(format!("http://{address}{path}"))
        .bearer_auth(ops_token())
}

async fn read_trace(server: &Gateway, ops: SocketAddr, id: &str) -> Value {
    timeout(WAIT, async {
        loop {
            let reply = ops_get(server, ops, &format!("/v1/requests/{id}/trace"))
                .send()
                .await
                .unwrap();
            if reply.status() == StatusCode::OK {
                break reply.json::<Value>().await.unwrap();
            }
            assert_eq!(reply.status(), StatusCode::NOT_FOUND);
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("complete trace becomes available")
}

#[tokio::test]
async fn m4_operational_access_metrics_and_replay_match_durable_fallback() {
    let (ops, settings) = ops_config("json", "").await;
    let mut fixture = Routed::start(RoutedOptions {
        extra: &settings,
        ..Default::default()
    })
    .await;
    let gateway = &fixture.gateway;
    let snapshot_path = format!("http://{ops}/v1/snapshot");
    for header in [None, Some("wrong"), Some(&gateway.gateway_token)] {
        let mut request = gateway.client.get(&snapshot_path);
        if let Some(header) = header {
            request = request.bearer_auth(header);
        }
        assert_eq!(request.send().await.unwrap().status(), 401);
    }
    for path in [
        "/metrics",
        "/v1/snapshot",
        "/v1/requests/example",
        "/v1/faults",
    ] {
        let denied = gateway
            .client
            .get(format!("http://{}{path}", gateway.address))
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), 404);
    }
    for path in [
        "/metrics",
        "/v1/snapshot",
        "/v1/requests/example",
        "/v1/faults",
    ] {
        assert_eq!(
            gateway
                .client
                .post(format!("http://{ops}{path}"))
                .bearer_auth(ops_token())
                .send()
                .await
                .unwrap()
                .status(),
            405
        );
    }
    for path in [
        "/v1/requests/SELECT%20secret",
        "/v1/snapshot?limit=100000",
        "/v1/requests/xyz/trace",
    ] {
        assert_eq!(
            ops_get(gateway, ops, path).send().await.unwrap().status(),
            400
        );
    }

    let call = fixture.call(routed_input("a-chat", true));
    for _ in 0..2 {
        let (mut socket, _) = fixture.gateway.upstream().await;
        http_reply(
            &mut socket,
            "503 Service Unavailable",
            "application/json",
            PROVIDER_DIAGNOSTIC.as_bytes(),
        )
        .await;
    }
    let (mut upstream, _) = fixture.anth().await;
    sse_start(&mut upstream).await;
    finish_anth(&mut upstream).await;
    let response = call.await.unwrap().unwrap();
    let id = request_id(&response);
    assert!(!stream_body(response, "a-chat").await.is_empty());
    fixture.no_more().await;
    let trace = read_trace(gateway, ops, &id).await;
    assert_eq!(trace["delivery"], "finished");
    assert_eq!(trace["request_id"], id);
    assert_eq!(trace["candidates"][0]["target"], "openai");
    assert_eq!(trace["committed"], true);
    assert_eq!(
        trace["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["phase"] == "sending")
            .count(),
        3
    );
    let metrics = ops_get(gateway, ops, "/metrics")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for metric in [
        "waybrace_authenticated_requests_total 1",
        "waybrace_upstream_dispatches_total 3",
        "waybrace_retries_total 1",
        "waybrace_fallbacks_total 1",
        "waybrace_upstream_failures_total{failure=\"server\"} 2",
        "waybrace_active_requests 0",
        "waybrace_active_streams 0",
        "waybrace_active_upstream_attempts 0",
        "waybrace_attempt_duration_seconds_count 3",
        "waybrace_first_event_seconds_count 1",
    ] {
        assert!(
            metrics.lines().any(|line| line == metric),
            "missing metric {metric}"
        );
    }
    let bound_before = metrics
        .lines()
        .filter(|line| !line.starts_with('#'))
        .count();
    for alias in ["unknown-0", "unknown-1", TEST_PROMPT] {
        let response = gateway
            .chat(routed_input(alias, false))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 404);
    }
    let after = ops_get(gateway, ops, "/metrics")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(
        after.lines().filter(|line| !line.starts_with('#')).count(),
        bound_before
    );
    assert!(after.contains("waybrace_rejected_requests_total{class=\"client\"} 7"));
    let snapshot: Value = ops_get(gateway, ops, "/v1/snapshot")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snapshot["attempts"], 3);
    assert_eq!(snapshot["targets"][0]["first_event"]["observations"], 1);
    assert_eq!(snapshot["budget"]["settled_micro"], 0);
    assert_eq!(snapshot["recent"][0]["request_id"], id);
    let inspect = executable()
        .arg("inspect")
        .arg(&id)
        .arg("--config")
        .arg(gateway.config_path())
        .args(["--output", "json"])
        .env("WB_TEST_OPS_TOKEN", ops_token())
        .output()
        .await
        .unwrap();
    assert!(inspect.status.success());
    assert!(inspect.stderr.is_empty());
    let inspection: Value = serde_json::from_slice(&inspect.stdout).unwrap();
    assert_eq!(inspection["trace_status"], "complete");
    assert_eq!(inspection["accounting"][0]["state"], "uncertain");
    assert_eq!(inspection["accounting"][2]["state"], "settled");
    assert_eq!(
        inspection["accounting"][2]["pricing_revision"],
        "local-zero-v1"
    );
    assert_eq!(gateway.attempts().await.len(), 3);
    let trace_file = gateway.directory.path().join("routing.json");
    let export = executable()
        .arg("inspect")
        .arg(&id)
        .arg("--config")
        .arg(gateway.config_path())
        .arg("--trace")
        .env("WB_TEST_OPS_TOKEN", ops_token())
        .output()
        .await
        .unwrap();
    assert!(export.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&export.stdout).unwrap(),
        trace
    );
    std::fs::write(&trace_file, &export.stdout).unwrap();
    let run = || async {
        executable()
            .arg("replay")
            .arg(&trace_file)
            .args(["--output", "json"])
            .output()
            .await
            .unwrap()
    };
    let first = run().await;
    let second = run().await;
    assert!(first.status.success());
    assert_eq!(first.stdout, second.stdout);
    let mut diverged = trace.clone();
    diverged["events"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|e| e["event"] == "decision")
        .unwrap()["result"] = json!({"kind":"advance"});
    std::fs::write(&trace_file, diverged.to_string()).unwrap();
    let result = run().await;
    assert_eq!(result.status.code(), Some(3));
    assert_eq!(
        serde_json::from_slice::<Value>(&result.stdout).unwrap()["event"],
        1
    );
    fixture.gateway.terminate().await;
    assert!(fixture.gateway.child.wait().await.unwrap().success());
    let mut logs = String::new();
    fixture
        .gateway
        .child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut logs)
        .await
        .unwrap();
    let log_events: Vec<Value> = logs
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for event in [
        "upstream_dispatch",
        "provider_completed",
        "attempt_accounting",
        "downstream_delivery",
    ] {
        assert!(log_events.iter().any(|log| log["event"] == event));
    }
    let persistence =
        std::fs::read(fixture.gateway.directory.path().join("ledger.sqlite3")).unwrap();
    for sentinel in [
        TEST_PROMPT,
        PROVIDER_DIAGNOSTIC,
        &fixture.gateway.gateway_token,
        &fixture.gateway.mock_token,
        &ops_token(),
        "Bearer ",
    ] {
        for output in [
            logs.as_bytes(),
            metrics.as_bytes(),
            after.as_bytes(),
            &inspect.stdout,
            &export.stdout,
            &persistence,
            &serde_json::to_vec(&snapshot).unwrap(),
        ] {
            assert!(
                !output
                    .windows(sentinel.len())
                    .any(|window| window == sentinel.as_bytes())
            );
        }
    }
}

#[tokio::test]
async fn m4_stream_disconnect_releases_gauges_and_retains_exposure() {
    let (ops, settings) = ops_config("text", "").await;
    let mut server = Gateway::start(&format!("{}{}", priced_legacy(10), settings)).await;
    let mut client = raw_chat(&server, false).await;
    let (mut upstream, _) = server.upstream().await;
    sse_start(&mut upstream).await;
    wire_chunk(&mut upstream, TEXT).await.unwrap();
    let headers = raw_headers(&mut client).await;
    assert!(headers.starts_with("HTTP/1.1 200"));
    let id = headers
        .lines()
        .find_map(|line| line.strip_prefix("x-request-id: "))
        .unwrap();
    let active: Value = ops_get(&server, ops, "/v1/snapshot")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(active["active_requests"], 1);
    assert_eq!(active["active_streams"], 1);
    assert_eq!(active["active_attempts"], 1);
    drop(client);
    assert_socket_closed(&mut upstream).await;
    let trace = read_trace(&server, ops, id).await;
    assert_eq!(trace["delivery"], "interrupted");
    let end: Value = ops_get(&server, ops, "/v1/snapshot")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(end["active_requests"], 0);
    assert_eq!(end["active_streams"], 0);
    assert_eq!(end["active_attempts"], 0);
    assert_eq!(end["budget"]["unresolved_micro"], 10);
    assert_error(
        server.chat(chat_input(false)).send().await.unwrap(),
        StatusCode::FORBIDDEN,
        "budget_exceeded",
    )
    .await;
    server.no_upstream_request().await;
    let metrics = ops_get(&server, ops, "/metrics")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics.contains("waybrace_budget_denials_total 1"));
    assert!(metrics.contains("waybrace_cancellations_total 1"));
    server.terminate().await;
    assert!(server.child.wait().await.unwrap().success());
    let mut logs = String::new();
    server
        .child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut logs)
        .await
        .unwrap();
    assert!(logs.contains("event=\"downstream_delivery\""));
    assert!(!logs.contains(TEST_PROMPT));
    assert!(!logs.contains('\x1b'));
}

#[tokio::test]
async fn m4_otlp_binary_payload_stays_local_and_collector_cannot_block_requests() {
    let collector = listener().await;
    let (ops, mut settings) = ops_config("off", "").await;
    writeln!(
        settings,
        "[telemetry.otlp]\nendpoint='http://{}/v1/traces'\nqueue=2\nbatch=2\ntimeout_ms=200",
        collector.local_addr().unwrap()
    )
    .unwrap();
    let mut server = Gateway::start(&settings).await;
    let first = tokio::spawn(server.chat(chat_input(false)).send());
    let (mut upstream, _) = server.upstream().await;
    send_open(&mut upstream).await;
    let response = first.await.unwrap().unwrap();
    let id = request_id(&response);
    assert_completion(response, "a-chat", "local reply").await;
    let (mut collector_socket, headers, bytes) = read_http(&collector).await;
    assert!(headers.starts_with("POST /v1/traces HTTP/1.1"));
    assert!(headers.contains("application/x-protobuf"));
    for sentinel in [
        "waybrace.request",
        "service.name",
        "request_id",
        &id,
        "delivery",
        "finished",
    ] {
        assert!(
            bytes
                .windows(sentinel.len())
                .any(|window| window == sentinel.as_bytes())
        );
    }
    for sentinel in [
        TEST_PROMPT,
        &server.mock_token,
        &server.gateway_token,
        &ops_token(),
        "TEST_SENTINEL_AMBIENT_OTLP_61",
    ] {
        assert!(!headers.contains(sentinel));
        assert!(
            !bytes
                .windows(sentinel.len())
                .any(|window| window == sentinel.as_bytes())
        );
    }
    assert!(!headers.contains("authorization:"));
    let second = tokio::spawn(server.chat(chat_input(false)).send());
    let (mut upstream, _) = server.upstream().await;
    send_open(&mut upstream).await;
    assert_completion(second.await.unwrap().unwrap(), "a-chat", "local reply").await;
    assert_socket_closed(&mut collector_socket).await;
    drop(collector);
    timeout(WAIT, async {
        loop {
            let metrics = ops_get(&server, ops, "/metrics")
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            if metrics.lines().any(|line| {
                line.starts_with("waybrace_telemetry_dropped_total{reason=\"export_failed\"}")
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(server.attempts().await.len(), 2);
    server.terminate().await;
    assert!(
        timeout(WAIT, server.child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

#[tokio::test]
async fn m4_retention_cannot_erase_attempts_and_has_a_hard_record_cap() {
    let (ops, settings) =
        ops_config("off", "max_records=1\nmax_age_seconds=1\ncleanup_batch=1").await;
    let server = Gateway::start(&format!("{}{}", priced_legacy(30), settings)).await;
    let mut ids = Vec::new();
    let mut db = server.database().await;
    for _ in 0..2 {
        let call = tokio::spawn(server.chat(chat_input(false)).send());
        let (mut upstream, _) = server.upstream().await;
        send_open(&mut upstream).await;
        let response = call.await.unwrap().unwrap();
        ids.push(request_id(&response));
        assert_completion(response, "a-chat", "local reply").await;
        if ids.len() == 1 {
            read_trace(&server, ops, &ids[0]).await;
        }
    }
    timeout(WAIT, async {
        loop {
            let metrics = ops_get(&server, ops, "/metrics")
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            if metrics.contains("waybrace_telemetry_dropped_total{reason=\"record_capacity\"} 1") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM operational_records")
        .fetch_one(&mut db)
        .await
        .unwrap();
    assert_eq!(count, 1);
    let absent: Value = ops_get(&server, ops, &format!("/v1/requests/{}", ids[1]))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(absent["trace_status"], "accounting_only");
    assert_eq!(absent["accounting"][0]["charge_micro"], 3);
    // The recorder performs an age-bounded cleanup on process restart.
    sqlx::query("UPDATE operational_records SET captured_at=0")
        .execute(&mut db)
        .await
        .unwrap();
    drop(db);
    let mut server = server;
    server.terminate().await;
    assert!(server.child.wait().await.unwrap().success());
    server.restart().await;
    timeout(WAIT, async {
        loop {
            let count: i64 = sqlx::query_scalar("SELECT count(*) FROM operational_records")
                .fetch_one(&mut server.database().await)
                .await
                .unwrap();
            if count == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(server.attempts().await.len(), 2);
    assert_eq!(
        server
            .attempts()
            .await
            .iter()
            .map(|row| row.charge_micro.unwrap())
            .sum::<i64>(),
        6
    );
}

#[tokio::test]
async fn m4_scraping_an_open_breaker_preserves_generation_and_counts_recovery() {
    let (ops, settings) = ops_config("off", "").await;
    let fixture = Routed::start(RoutedOptions {
        threshold: 1,
        cooldown_ms: 400,
        open_attempts: 1,
        extra: &settings,
        ..Default::default()
    })
    .await;
    let gateway = &fixture.gateway;
    let request = fixture.call(routed_input("open-only", false));
    let (mut open, _) = gateway.upstream().await;
    http_reply(
        &mut open,
        "503 Service Unavailable",
        "application/json",
        b"",
    )
    .await;
    assert_eq!(request.await.unwrap().unwrap().status(), 503);
    for _ in 0..2 {
        let snapshot: Value = ops_get(gateway, ops, "/v1/snapshot")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let target = snapshot["targets"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "openai")
            .unwrap();
        assert_eq!(target["breaker"]["stage"], "open");
        assert_eq!(target["breaker"]["generation"], 1);
    }
    let skipped = fixture.call(routed_input("a-chat", false));
    let (mut secondary, _) = fixture.anth().await;
    send_anth(&mut secondary).await;
    let skipped = skipped.await.unwrap().unwrap();
    let id = request_id(&skipped);
    assert_completion(skipped, "a-chat", "anthropic reply").await;
    let trace = read_trace(gateway, ops, &id).await;
    assert_eq!(
        trace["events"][0]["result"],
        json!({"kind":"skip","value":"open"})
    );
    fixture.no_more().await;
    tokio::time::sleep_until(Instant::now() + Duration::from_millis(400)).await;
    let probe = fixture.call(routed_input("open-only", false));
    let (mut open, _) = gateway.upstream().await;
    let during: Value = ops_get(gateway, ops, "/v1/snapshot")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let target = during["targets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "openai")
        .unwrap();
    assert_eq!(target["breaker"]["stage"], "half_open");
    send_open(&mut open).await;
    assert_completion(probe.await.unwrap().unwrap(), "open-only", "local reply").await;
    fixture.no_more().await;
    let metrics = ops_get(gateway, ops, "/metrics")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for stage in ["open", "half_open", "closed"] {
        assert!(metrics.contains(&format!(
            "waybrace_breaker_transitions_total{{to=\"{stage}\"}} 1"
        )));
    }
    assert!(metrics.contains("waybrace_breaker_state{target=\"openai\"} 0"));
    assert_eq!(gateway.attempts().await.len(), 3);
}
