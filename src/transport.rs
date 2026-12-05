use std::{error::Error as _, io, sync::Arc, time::Duration};

use axum::body::Bytes;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use tokio::time::{Instant, timeout_at};

use crate::{
    auth::has_token_format,
    config::{Limits, TargetConfig, Timeouts},
    destination::{DnsError, Mode, Resolver},
    failure::{Failure, FailureKind as F},
    provider::ProviderKind,
};

pub(crate) struct Transport {
    client: reqwest::Client,
    limits: Limits,
    timeouts: Timeouts,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum TransportError {
    #[error(
        "Mock credential environment variable must contain a local wb_mock_ or wb_anthropic_ token of the configured protocol."
    )]
    InvalidMockCredential,
    #[error("Public provider credential is missing or invalid.")]
    InvalidPublicCredential,
    #[error("Cannot initialize the HTTP client.")]
    Client,
}

pub(crate) struct Destination {
    endpoint: reqwest::Url,
    headers: HeaderMap,
    pub(crate) mode: Mode,
}

impl Destination {
    pub(crate) fn new(config: &TargetConfig) -> Result<Self, TransportError> {
        let headers = if let Some(prefix) = config.kind.credential_prefix() {
            let error = || match config.mode {
                Mode::PublicHttps => TransportError::InvalidPublicCredential,
                Mode::Mock | Mode::LocalOllama => TransportError::InvalidMockCredential,
            };
            let env = config.credential_env.as_deref().ok_or_else(error)?;
            let token = std::env::var(env).map_err(|_| error())?;
            provider_headers(config.kind, config.mode, prefix, &token).ok_or_else(error)?
        } else {
            HeaderMap::new()
        };
        Ok(Self {
            endpoint: config.endpoint.clone(),
            headers,
            mode: config.mode,
        })
    }
}

fn provider_headers(
    kind: ProviderKind,
    mode: Mode,
    prefix: &str,
    token: &str,
) -> Option<HeaderMap> {
    let public = mode == Mode::PublicHttps;
    let valid = if public {
        !token.is_empty()
            && token.len() <= 1024
            && token.bytes().all(|b| b.is_ascii_graphic())
            && !["wb_mock_", "wb_anthropic_", "wb_dev_", "wb_ops_"]
                .iter()
                .any(|p| token.starts_with(p))
    } else {
        has_token_format(token, prefix)
    };
    if !valid {
        return None;
    }
    let mut headers = HeaderMap::new();
    if kind == ProviderKind::Anthropic {
        headers.insert(
            "anthropic-version",
            HeaderValue::from_static(if public { "2026-10-21" } else { "2023-06-01" }),
        );
    }
    let (name, mut value) = match kind {
        ProviderKind::OpenAi => (
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).ok()?,
        ),
        ProviderKind::Anthropic => (
            header::HeaderName::from_static("x-api-key"),
            HeaderValue::from_str(token).ok()?,
        ),
        ProviderKind::Ollama => return None,
    };
    value.set_sensitive(true);
    headers.insert(name, value);
    Some(headers)
}

impl Transport {
    pub(crate) fn new(limits: Limits, timeouts: Timeouts) -> Result<Self, TransportError> {
        let client = client_builder(timeouts.connect, Resolver::new(timeouts.connect))
            .build()
            .map_err(|_| TransportError::Client)?;
        Ok(Self {
            client,
            limits,
            timeouts,
        })
    }

    pub(crate) async fn post(
        &self,
        destination: &Destination,
        payload: Vec<u8>,
        expected_type: &str,
        deadline: Instant,
        dispatch: impl FnOnce(),
    ) -> Result<BoundedResponse, Failure> {
        let started = Instant::now();
        if started >= deadline {
            return Err(F::Timeout.into());
        }
        let request = self
            .client
            .post(destination.endpoint.clone())
            .headers(destination.headers.clone())
            .header(header::ACCEPT, expected_type)
            .header(header::CONNECTION, "close")
            .header(header::CONTENT_TYPE, "application/json")
            .body(payload)
            .build()
            .map_err(|_| F::Internal)?;
        dispatch();
        let response = timeout_at(
            deadline.min(started + self.timeouts.upstream_header),
            self.client.execute(request),
        )
        .await
        .map_err(|_| F::Timeout)?
        .map_err(transport_failure)?;
        if let Some(failure) = classify_status(response.status(), response.headers()) {
            return Err(failure);
        }
        let mut encodings = response.headers().get_all(header::CONTENT_ENCODING).iter();
        let identity_encoding =
            encodings.next().is_none_or(|value| value == "identity") && encodings.next().is_none();
        if !identity_encoding
            || !has_media_type(response.headers(), expected_type)
            || response
                .content_length()
                .is_some_and(|length| length > self.limits.response_bytes as u64)
        {
            return Err(F::Malformed.into());
        }
        Ok(BoundedResponse {
            response,
            deadline,
            idle: self.timeouts.idle,
            remaining: self.limits.response_bytes,
        })
    }
}

fn transport_failure(error: reqwest::Error) -> Failure {
    if error.is_timeout() {
        return F::Timeout.into();
    }
    let mut cause = error.source();
    while let Some(error) = cause {
        if let Some(error) = error.downcast_ref::<DnsError>() {
            return match error {
                DnsError::Unsafe => F::Capability,
                DnsError::Unavailable => F::Transport,
                DnsError::Timeout => F::Timeout,
            }
            .into();
        }
        if error.downcast_ref::<io::Error>().is_some_and(|error| {
            matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::ConnectionRefused
            )
        }) {
            return F::Transport.into();
        }
        cause = error.source();
    }
    if error.is_connect() {
        F::Transport.into()
    } else {
        F::Malformed.into()
    }
}

fn classify_status(status: StatusCode, headers: &HeaderMap) -> Option<Failure> {
    let kind = match status {
        StatusCode::OK => return None,
        StatusCode::TOO_MANY_REQUESTS => F::Throttled,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => F::Authentication,
        StatusCode::REQUEST_TIMEOUT => F::Timeout,
        status if status.is_server_error() => F::Server,
        status if status.is_client_error() => F::Capability,
        _ => F::Malformed,
    };
    let retry_after = kind
        .retryable()
        .then(|| {
            let mut values = headers.get_all(header::RETRY_AFTER).iter();
            let value = values.next()?.to_str().ok()?;
            if values.next().is_some()
                || value.is_empty()
                || !value.bytes().all(|byte| byte.is_ascii_digit())
            {
                return None;
            }
            value.parse().ok().map(Duration::from_secs)
        })
        .flatten();
    Some(Failure { kind, retry_after })
}

fn client_builder(connect_timeout: Duration, resolver: Resolver) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .http1_only()
        .tls_backend_rustls()
        .min_tls_version(reqwest::tls::Version::TLS_1_2)
        .dns_resolver(Arc::new(resolver))
        .http1_max_headers(48)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(connect_timeout)
        .pool_max_idle_per_host(0)
}

pub(crate) fn has_media_type(headers: &axum::http::HeaderMap, expected: &str) -> bool {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let Some(value) = values.next().and_then(|value| value.to_str().ok()) else {
        return false;
    };
    values.next().is_none()
        && value
            .split(';')
            .next()
            .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case(expected))
}

pub(crate) struct BoundedResponse {
    response: reqwest::Response,
    deadline: Instant,
    idle: Duration,
    remaining: usize,
}

impl BoundedResponse {
    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(crate) async fn chunk(&mut self, until: Instant) -> Result<Option<Bytes>, Failure> {
        let until = until.min(self.deadline).min(Instant::now() + self.idle);
        if Instant::now() >= until {
            return Err(F::Timeout.into());
        }
        let chunk = timeout_at(until, self.response.chunk())
            .await
            .map_err(|_| F::Timeout)?
            .map_err(transport_failure)?;
        if let Some(chunk) = &chunk {
            self.remaining = self
                .remaining
                .checked_sub(chunk.len())
                .ok_or(F::Malformed)?;
        }
        Ok(chunk)
    }

    pub(crate) async fn collect(mut self) -> Result<Vec<u8>, Failure> {
        let mut output = Vec::new();
        while let Some(chunk) = self.chunk(self.deadline).await? {
            output.extend_from_slice(&chunk);
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn connect_deadline_cancels_a_stalled_connector() {
        let limit = Duration::from_millis(100);
        let client = client_builder(limit, Resolver::new(limit))
            .connector_layer(tower::filter::AsyncFilterLayer::new(|request| async move {
                // Stall before the real TCP dial so the test cannot depend on
                // a kernel backlog, DNS, or a reachable address.
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok::<_, std::convert::Infallible>(request)
            }))
            .build()
            .unwrap();
        let started = Instant::now();
        let result = client
            .post("http://127.0.0.1:1/v1/chat/completions")
            .send()
            .await;
        assert!(result.is_err_and(|error| error.is_timeout()));
        assert_eq!(started.elapsed(), limit);
    }
}

#[cfg(test)]
mod classification_tests {
    use super::*;

    #[test]
    fn status_classification_keeps_retryable_failures_and_authentication_distinct() {
        let mut headers = HeaderMap::new();
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("2"));
        for (status, kind) in [
            (StatusCode::TOO_MANY_REQUESTS, F::Throttled),
            (StatusCode::GATEWAY_TIMEOUT, F::Server),
            (StatusCode::UNAUTHORIZED, F::Authentication),
            (StatusCode::FORBIDDEN, F::Authentication),
            (StatusCode::BAD_REQUEST, F::Capability),
            (StatusCode::TEMPORARY_REDIRECT, F::Malformed),
        ] {
            let error = classify_status(status, &headers).unwrap();
            assert_eq!(error.kind, kind);
            assert_eq!(
                error.retry_after,
                kind.retryable().then_some(Duration::from_secs(2))
            );
        }
        for value in [
            "Wed, 21 Oct 2015 07:28:00 GMT",
            "+1",
            "18446744073709551616",
        ] {
            headers.insert(header::RETRY_AFTER, HeaderValue::from_str(value).unwrap());
            assert!(
                classify_status(StatusCode::TOO_MANY_REQUESTS, &headers)
                    .unwrap()
                    .retry_after
                    .is_none()
            );
        }
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        headers.append(header::RETRY_AFTER, HeaderValue::from_static("2"));
        assert!(
            classify_status(StatusCode::TOO_MANY_REQUESTS, &headers)
                .unwrap()
                .retry_after
                .is_none()
        );
    }
}

#[cfg(test)]
mod tls_tests {
    use super::*;
    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use std::{
        net::SocketAddr,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        time::timeout,
    };
    use tokio_rustls::{
        TlsAcceptor,
        rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer},
    };

    use crate::destination::Fixture;

    const WAIT: Duration = Duration::from_secs(5);
    const OFFICIAL: &str = "api.openai.com";

    async fn listener() -> TcpListener {
        TcpListener::bind("127.0.0.1:0").await.unwrap()
    }

    fn certificate(name: &str) -> (TlsAcceptor, reqwest::Certificate) {
        let CertifiedKey { cert, signing_key } =
            generate_simple_self_signed(vec![name.into()]).unwrap();
        let anchor = reqwest::Certificate::from_der(cert.der()).unwrap();
        let config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
            )
            .unwrap();
        (TlsAcceptor::from(Arc::new(config)), anchor)
    }

    fn transport(
        lookup: impl Fn() -> Vec<SocketAddr> + Send + Sync + 'static,
        socket: SocketAddr,
        anchor: Option<reqwest::Certificate>,
    ) -> Transport {
        let timeouts = Timeouts::default();
        let resolver = Resolver::fixture(
            timeouts.connect,
            Fixture {
                lookup: Box::new(lookup),
                approved_socket: socket,
            },
        );
        let builder = client_builder(timeouts.connect, resolver);
        let builder = match anchor {
            Some(anchor) => builder.tls_certs_only([anchor]),
            None => builder,
        };
        Transport {
            client: builder.build().unwrap(),
            timeouts,
            limits: Limits::default(),
        }
    }

    fn target(socket: SocketAddr) -> Destination {
        let token = ["LOCAL", "PUBLIC", "FIXTURE", "CREDENTIAL"].join("_");
        Destination {
            endpoint: format!("https://{OFFICIAL}:{}/v1/chat/completions", socket.port())
                .parse()
                .unwrap(),
            headers: provider_headers(ProviderKind::OpenAi, Mode::PublicHttps, "wb_mock_", &token)
                .unwrap(),
            mode: Mode::PublicHttps,
        }
    }

    async fn execute(
        transport: &Transport,
        target: &Destination,
    ) -> Result<BoundedResponse, Failure> {
        transport
            .post(
                target,
                b"{}".to_vec(),
                "application/json",
                Instant::now() + WAIT,
                || {},
            )
            .await
    }

    #[tokio::test]
    async fn validated_dns_socket_preserves_sni_and_never_resolves_again_after_rebind() {
        let listener = listener().await;
        let socket = listener.local_addr().unwrap();
        let (acceptor, anchor) = certificate(OFFICIAL);
        let lookups = Arc::new(AtomicUsize::new(0));
        let server = async {
            let (tcp, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
            let mut tls = timeout(WAIT, acceptor.accept(tcp)).await.unwrap().unwrap();
            assert_eq!(tls.get_ref().1.server_name(), Some(OFFICIAL));
            let mut request = Vec::new();
            timeout(WAIT, async {
                while !request.ends_with(b"\r\n\r\n") {
                    assert!(request.len() < 4096);
                    request.push(tls.read_u8().await.unwrap());
                }
            })
            .await
            .unwrap();
            let request = std::str::from_utf8(&request).unwrap();
            assert!(request.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
            assert!(request.contains(&format!("host: {OFFICIAL}:{}", socket.port())));
            assert!(request.contains("authorization: Bearer LOCAL_PUBLIC_FIXTURE_CREDENTIAL"));
            assert!(!request.contains("x-api-key:"));
            let mut body = [0; 2];
            tls.read_exact(&mut body).await.unwrap();
            assert_eq!(&body, b"{}");
            tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").await.unwrap();
        };
        let counts = lookups.clone();
        let transport = transport(
            move || {
                if counts.fetch_add(1, Ordering::Relaxed) == 0 {
                    vec!["8.8.8.8:0".parse().unwrap()]
                } else {
                    vec!["8.8.8.8:0".parse().unwrap(), "127.0.0.1:0".parse().unwrap()]
                }
            },
            socket,
            Some(anchor),
        );
        let target = target(socket);
        let (first, ()) = tokio::join!(execute(&transport, &target), server);
        assert_eq!(first.unwrap().collect().await.unwrap(), b"{}");
        assert_eq!(lookups.load(Ordering::Relaxed), 1);
        assert!(
            execute(&transport, &target)
                .await
                .is_err_and(|e| e.kind == F::Capability)
        );
        assert_eq!(lookups.load(Ordering::Relaxed), 2);
        assert!(
            timeout(Duration::from_millis(30), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn rustls_rejects_untrusted_certs_and_wrong_hostnames() {
        for (name, trust) in [(OFFICIAL, false), ("unrelated.invalid", true)] {
            let listener = listener().await;
            let socket = listener.local_addr().unwrap();
            let (acceptor, root) = certificate(name);
            let transport = transport(
                || vec!["8.8.8.8:0".parse().unwrap()],
                socket,
                trust.then_some(root),
            );
            let server = async {
                let (peer, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
                assert!(timeout(WAIT, acceptor.accept(peer)).await.unwrap().is_err());
            };
            let destination = target(socket);
            let (result, ()) = tokio::join!(execute(&transport, &destination), server);
            assert!(result.is_err_and(|e| e.kind == F::Transport));
        }
    }

    #[test]
    fn public_tls_ignores_environment_proxies_and_refuses_redirects() {
        const CHILD: &str = "WB_TLS_PROXY_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "transport::tls_tests::public_tls_ignores_environment_proxies_and_refuses_redirects"])
                .env(CHILD, "1").env("HTTPS_PROXY", "http://127.0.0.1:9")
                .env("https_proxy", "http://127.0.0.1:9").env("NO_PROXY", "").env("no_proxy", "")
                .output().unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stdout)
            );
            return;
        }
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let listener = listener().await;
            let socket = listener.local_addr().unwrap();
            let (acceptor, root) = certificate(OFFICIAL);
            let lookups = Arc::new(AtomicUsize::new(0));
            let counts = lookups.clone();
            let transport = transport(move || {
                counts.fetch_add(1, Ordering::Relaxed);
                vec!["8.8.8.8:0".parse().unwrap()]
            }, socket, Some(root));
            let destination = target(socket);
            let server = async {
                let (peer, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
                let mut tls = timeout(WAIT, acceptor.accept(peer)).await.unwrap().unwrap();
                let mut request = [0; 1024];
                assert!(tls.read(&mut request).await.unwrap() > 0);
                tls.write_all(b"HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:9/stolen\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
            };
            let (result, ()) = tokio::join!(execute(&transport, &destination), server);
            assert!(result.is_err_and(|e| e.kind == F::Malformed));
            assert_eq!(lookups.load(Ordering::Relaxed), 1);
            assert!(timeout(Duration::from_millis(30), listener.accept()).await.is_err());
        });
    }

    #[test]
    fn credential_modes_and_native_protocol_headers_are_disjoint() {
        let mock = format!("wb_mock_{}", "a".repeat(64));
        let public = ["LOCAL", "TLS", "FIXTURE"].join("-");
        for invalid in [
            &*mock,
            "wb_dev_credential",
            "wb_ops_credential",
            "a\r\nb",
            "",
            "a b",
        ] {
            assert!(
                provider_headers(ProviderKind::OpenAi, Mode::PublicHttps, "wb_mock_", invalid)
                    .is_none()
            );
        }
        assert!(provider_headers(ProviderKind::OpenAi, Mode::Mock, "wb_mock_", &public).is_none());
        let open =
            provider_headers(ProviderKind::OpenAi, Mode::PublicHttps, "wb_mock_", &public).unwrap();
        let anth = provider_headers(
            ProviderKind::Anthropic,
            Mode::PublicHttps,
            "wb_anthropic_",
            &public,
        )
        .unwrap();
        assert!(open[header::AUTHORIZATION].is_sensitive());
        assert!(anth["x-api-key"].is_sensitive());
        assert!(!open.contains_key("x-api-key") && !anth.contains_key(header::AUTHORIZATION));
        assert_eq!(anth["anthropic-version"], "2026-10-21");
        assert!(!format!("{open:?}{anth:?}").contains(&public));
    }
}
