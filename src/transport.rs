use std::{error::Error as _, io, time::Duration};

use axum::body::Bytes;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use tokio::time::{Instant, timeout_at};

use crate::{
    auth::has_token_format,
    config::{Limits, TargetConfig, Timeouts},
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
    #[error("Cannot initialize the HTTP client.")]
    Client,
}

pub(crate) struct Destination {
    endpoint: reqwest::Url,
    headers: HeaderMap,
}

impl Destination {
    pub(crate) fn new(config: &TargetConfig) -> Result<Self, TransportError> {
        let mut headers = HeaderMap::new();
        if let Some(prefix) = config.kind.credential_prefix() {
            let env = config
                .credential_env
                .as_deref()
                .ok_or(TransportError::InvalidMockCredential)?;
            let token = std::env::var(env).map_err(|_| TransportError::InvalidMockCredential)?;
            if !has_token_format(&token, prefix) {
                return Err(TransportError::InvalidMockCredential);
            }
            let (name, value) = if config.kind == ProviderKind::OpenAi {
                (
                    header::AUTHORIZATION,
                    HeaderValue::from_str(&format!("Bearer {token}")),
                )
            } else {
                headers.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
                (
                    header::HeaderName::from_static("x-api-key"),
                    HeaderValue::from_str(&token),
                )
            };
            let mut value = value.map_err(|_| TransportError::InvalidMockCredential)?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        Ok(Self {
            endpoint: config.endpoint.clone(),
            headers,
        })
    }
}

impl Transport {
    pub(crate) fn new(limits: Limits, timeouts: Timeouts) -> Result<Self, TransportError> {
        let client = mock_client_builder(timeouts.connect)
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
        if !has_media_type(response.headers(), expected_type)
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
    if error.is_connect() {
        return F::Transport.into();
    }
    let mut cause = error.source();
    while let Some(error) = cause {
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
    F::Malformed.into()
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

fn mock_client_builder(connect_timeout: Duration) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .http1_only()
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
        let client = mock_client_builder(limit)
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
