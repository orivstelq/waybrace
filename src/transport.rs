use std::time::Duration;

use axum::body::Bytes;
use axum::http::{HeaderValue, header};
use serde::Serialize;
use tokio::time::{Instant, timeout_at};

use crate::{
    api_error::ApiError,
    auth::has_token_format,
    config::{Limits, Timeouts},
};

pub(crate) struct Transport {
    client: reqwest::Client,
    endpoint: reqwest::Url,
    credential: HeaderValue,
    limits: Limits,
    timeouts: Timeouts,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum TransportError {
    #[error("Mock credential environment variable must contain a local wb_mock_ token.")]
    InvalidMockCredential,
    #[error("Cannot initialize the HTTP client.")]
    Client,
}

impl Transport {
    pub(crate) fn new(
        endpoint: reqwest::Url,
        credential_env: &str,
        limits: Limits,
        timeouts: Timeouts,
    ) -> Result<Self, TransportError> {
        let token =
            std::env::var(credential_env).map_err(|_| TransportError::InvalidMockCredential)?;
        if !has_token_format(&token, "wb_mock_") {
            return Err(TransportError::InvalidMockCredential);
        }
        let mut credential = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| TransportError::InvalidMockCredential)?;
        credential.set_sensitive(true);
        let client = mock_client_builder(timeouts.connect)
            .build()
            .map_err(|_| TransportError::Client)?;
        Ok(Self {
            client,
            endpoint,
            credential,
            limits,
            timeouts,
        })
    }

    pub(crate) async fn post(
        &self,
        payload: &impl Serialize,
        is_stream: bool,
        request_deadline: Instant,
    ) -> Result<BoundedResponse, ApiError> {
        let started = Instant::now();
        if started >= request_deadline {
            return Err(ApiError::UpstreamTimeout);
        }
        let deadline = request_deadline.min(started + self.timeouts.attempt);
        let expected_type = if is_stream {
            "text/event-stream"
        } else {
            "application/json"
        };
        let send = self
            .client
            .post(self.endpoint.clone())
            .header(header::AUTHORIZATION, self.credential.clone())
            .header(header::ACCEPT, expected_type)
            .header(header::CONNECTION, "close")
            .json(payload)
            .send();
        let response = timeout_at(deadline.min(started + self.timeouts.upstream_header), send)
            .await
            .map_err(|_| ApiError::UpstreamTimeout)?
            .map_err(|error| {
                if error.is_timeout() {
                    ApiError::UpstreamTimeout
                } else if error.is_connect() {
                    ApiError::UpstreamUnavailable
                } else {
                    ApiError::UpstreamResponse
                }
            })?;
        let status = response.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            return Err(ApiError::UpstreamUnavailable);
        }
        if status != reqwest::StatusCode::OK
            || !has_media_type(response.headers(), expected_type)
            || response
                .content_length()
                .is_some_and(|length| length > self.limits.response_bytes as u64)
        {
            return Err(ApiError::UpstreamResponse);
        }
        Ok(BoundedResponse {
            response,
            deadline,
            idle: self.timeouts.idle,
            remaining: self.limits.response_bytes,
        })
    }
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

    pub(crate) async fn chunk(&mut self, until: Instant) -> Result<Option<Bytes>, ApiError> {
        let until = until.min(self.deadline).min(Instant::now() + self.idle);
        if Instant::now() >= until {
            return Err(ApiError::UpstreamTimeout);
        }
        let chunk = timeout_at(until, self.response.chunk())
            .await
            .map_err(|_| ApiError::UpstreamTimeout)?
            .map_err(|_| ApiError::UpstreamResponse)?;
        if let Some(chunk) = &chunk {
            self.remaining = self
                .remaining
                .checked_sub(chunk.len())
                .ok_or(ApiError::UpstreamResponse)?;
        }
        Ok(chunk)
    }

    pub(crate) async fn collect(mut self) -> Result<Vec<u8>, ApiError> {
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
