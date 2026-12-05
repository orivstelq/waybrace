use std::{io, sync::Arc, time::Duration};

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
    response::Response,
};
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, sync::watch, task::JoinSet, time::timeout};

use crate::{
    breaker::Snapshot as BreakerSnapshot,
    ledger::{Ledger, Summary, unix_time},
    routing::Routing,
};

use super::{
    Telemetry,
    config::{Operations, credential_digest},
    metrics::Latency,
    replay,
    store::{self, Inspection, Recent},
};

pub(crate) const MAX_RESPONSE: usize = 192 * 1024;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("Cannot initialize operational metrics.")]
    Metrics,
    #[error("Operational interface is disabled or its credential is invalid.")]
    Credential,
    #[error("Cannot bind operational listener ({0}).")]
    Bind(io::ErrorKind),
    #[error("Operational endpoint unavailable.")]
    Unavailable,
    #[error("Invalid operational request identifier.")]
    Identifier,
    #[error("Request metadata or complete trace is unavailable.")]
    Missing,
}

pub(crate) struct Interface {
    config: Operations,
    credential: [u8; 32],
    listener: TcpListener,
    pool: SqlitePool,
}

struct Api {
    config: Operations,
    credential: [u8; 32],
    pool: SqlitePool,
    ledger: Arc<Ledger>,
    routing: Arc<Routing>,
    telemetry: Arc<Telemetry>,
    instance: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Snapshot {
    pub(crate) version: u8,
    pub(crate) generated_at: i64,
    pub(crate) uptime_ms: u64,
    pub(crate) instance: String,
    pub(crate) authenticated_requests: u64,
    pub(crate) active_requests: i64,
    pub(crate) active_streams: i64,
    pub(crate) attempts: u64,
    pub(crate) active_attempts: i64,
    pub(crate) request_latency: Latency,
    pub(crate) budget: Option<Summary>,
    pub(crate) recent: Option<Vec<Recent>>,
    pub(crate) targets: Vec<Target>,
    pub(crate) records_enabled: bool,
    pub(crate) record_queue_depth: Option<usize>,
    pub(crate) telemetry_dropped: std::collections::BTreeMap<String, u64>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Target {
    pub(crate) name: String,
    pub(crate) provider: String,
    pub(crate) capacity: usize,
    pub(crate) acquired: usize,
    pub(crate) breaker: Option<BreakerSnapshot>,
    pub(crate) failures: u64,
    pub(crate) first_event: Latency,
}

impl Interface {
    pub(crate) async fn bind(config: Operations, ledger: &Ledger) -> Result<Self, Error> {
        let credential = config
            .credential()
            .as_deref()
            .and_then(credential_digest)
            .ok_or(Error::Credential)?;
        let listener = TcpListener::bind(config.listener)
            .await
            .map_err(|e| Error::Bind(e.kind()))?;
        let pool = store::pool(ledger, true, config.timeout());
        Ok(Self {
            config,
            credential,
            listener,
            pool,
        })
    }

    pub(crate) async fn run(
        self,
        routing: Arc<Routing>,
        telemetry: Arc<Telemetry>,
        ledger: Arc<Ledger>,
        instance: String,
        mut exit: watch::Receiver<bool>,
    ) {
        let Self {
            listener,
            config,
            credential,
            pool,
        } = self;
        let connections = config.connections;
        let api = Arc::new(Api {
            config,
            credential,
            pool,
            ledger,
            routing,
            telemetry,
            instance,
        });
        let mut sessions = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = exit.changed() => break,
                _ = sessions.join_next(), if !sessions.is_empty() => {},
                accepted = listener.accept(), if sessions.len() < connections => {
                    let Ok((socket, _)) = accepted else { break };
                    let api = api.clone();
                    sessions.spawn(async move {
                        let duration = api.config.timeout();
                        let service = service_fn(move |request| {
                            let api = api.clone();
                            async move { Ok::<_, std::convert::Infallible>(api.handle(request).await) }
                        });
                        let mut builder = http1::Builder::new();
                        builder.keep_alive(false).max_buf_size(8192).max_headers(20)
                            .timer(TokioTimer::new()).header_read_timeout(duration);
                        let _ = timeout(duration.saturating_mul(2),
                            builder.serve_connection(TokioIo::new(socket), service)).await;
                    });
                }
            }
        }
        sessions.shutdown().await;
        api.pool.close().await;
    }
}

impl Api {
    fn authorized(&self, headers: &HeaderMap) -> bool {
        let mut all = headers.get_all(header::AUTHORIZATION).iter();
        let digest = all
            .next()
            .and_then(|value| value.to_str().ok())
            .and_then(|header| header.strip_prefix("Bearer "))
            .and_then(credential_digest);
        all.next().is_none()
            && digest.is_some_and(|value| bool::from(value.ct_eq(&self.credential)))
    }

    async fn handle(&self, request: Request<Incoming>) -> Response {
        let status = |status| response(status, "text/plain", Bytes::new());
        if !self.authorized(request.headers()) {
            return status(StatusCode::UNAUTHORIZED);
        }
        if request.method() != Method::GET {
            return status(StatusCode::METHOD_NOT_ALLOWED);
        }
        if request.uri().query().is_some() {
            return status(StatusCode::BAD_REQUEST);
        }
        if request.headers().contains_key(header::TRANSFER_ENCODING)
            || request
                .headers()
                .get(header::CONTENT_LENGTH)
                .is_some_and(|len| len != "0")
        {
            return status(StatusCode::BAD_REQUEST);
        }
        timeout(self.config.timeout(), self.read(request.uri().path()))
            .await
            .unwrap_or_else(|_| status(StatusCode::SERVICE_UNAVAILABLE))
    }

    async fn read(&self, path: &str) -> Response {
        let status = |status| response(status, "text/plain", Bytes::new());
        let cutoff = self
            .config
            .records
            .map(|r| unix_time().saturating_sub(r.max_age_seconds));
        match path {
            "/metrics" if self.config.metrics => {
                self.targets();
                self.telemetry
                    .metrics
                    .queue
                    .set(self.telemetry.queue_depth().unwrap_or(0) as i64);
                self.telemetry.metrics.encode().map_or_else(
                    |_| status(StatusCode::SERVICE_UNAVAILABLE),
                    |data| {
                        response(
                            StatusCode::OK,
                            "text/plain; version=0.0.4; charset=utf-8",
                            data.into(),
                        )
                    },
                )
            }
            "/v1/snapshot" => json(&self.snapshot(cutoff).await),
            other => {
                let Some(suffix) = other.strip_prefix("/v1/requests/") else {
                    return status(StatusCode::NOT_FOUND);
                };
                let export = suffix.ends_with("/trace");
                let id = suffix.strip_suffix("/trace").unwrap_or(suffix);
                if !replay::request_id(id) {
                    return status(StatusCode::BAD_REQUEST);
                }
                match store::inspect(&self.pool, id, cutoff).await {
                    Ok(data) if export => data
                        .trace
                        .filter(|trace| trace.complete && trace.verify().is_ok())
                        .map_or_else(|| status(StatusCode::NOT_FOUND), |trace| json(&trace)),
                    Ok(data) => json(&data),
                    Err(_) => status(StatusCode::SERVICE_UNAVAILABLE),
                }
            }
        }
    }

    fn targets(&self) -> Vec<Target> {
        let metrics = &self.telemetry.metrics;
        metrics
            .capacity
            .with_label_values(&["requests"])
            .set(self.routing.limits.requests as i64);
        self.routing
            .target_views()
            .map(|(name, provider, max, acquired, breaker)| {
                let value = match breaker.map(|snapshot| snapshot.stage) {
                    Some(crate::breaker::Stage::Closed) => 0,
                    Some(crate::breaker::Stage::Open) => 1,
                    Some(crate::breaker::Stage::HalfOpen) => 2,
                    None => -1,
                };
                metrics.breakers.with_label_values(&[name]).set(value);
                metrics
                    .capacity
                    .with_label_values(&[&format!("target:{name}")])
                    .set(max as i64);
                Target {
                    name: name.into(),
                    provider: provider.into(),
                    capacity: max,
                    acquired,
                    breaker,
                    failures: metrics.target_failures.with_label_values(&[name]).get(),
                    first_event: Latency::from(
                        &metrics.target_first_event.with_label_values(&[name]),
                    ),
                }
            })
            .collect()
    }

    async fn snapshot(&self, cutoff: Option<i64>) -> Snapshot {
        let m = &self.telemetry.metrics;
        let now = unix_time();
        let budget = timeout(
            self.config.timeout() / 2,
            self.ledger.summary_from(&self.pool, None, now),
        );
        let recent = async {
            if let Some(cutoff) = cutoff {
                timeout(
                    self.config.timeout() / 2,
                    store::recent(&self.pool, self.config.recent, cutoff),
                )
                .await
                .ok()?
                .ok()
            } else {
                None
            }
        };
        let (budget, recent) = tokio::join!(budget, recent);
        Snapshot {
            version: 1,
            generated_at: now,
            uptime_ms: self.telemetry.started.elapsed().as_millis() as u64,
            instance: self.instance.clone(),
            authenticated_requests: m.authenticated.get(),
            active_requests: m.requests.get(),
            active_streams: m.streams.get(),
            attempts: m.dispatches.get(),
            active_attempts: m.attempts.get(),
            request_latency: Latency::from(&m.request_time),
            budget: budget.ok().and_then(Result::ok),
            recent,
            targets: self.targets(),
            records_enabled: cutoff.is_some(),
            record_queue_depth: self.telemetry.queue_depth(),
            telemetry_dropped: self.telemetry.drop_counts(),
        }
    }
}

fn response(status: StatusCode, content_type: &'static str, bytes: Bytes) -> Response {
    if bytes.len() > MAX_RESPONSE {
        return response(StatusCode::SERVICE_UNAVAILABLE, "text/plain", Bytes::new());
    }
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static(content_type),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

fn json(value: &impl Serialize) -> Response {
    serde_json::to_vec(value).map_or_else(
        |_| response(StatusCode::SERVICE_UNAVAILABLE, "text/plain", Bytes::new()),
        |body| response(StatusCode::OK, "application/json", body.into()),
    )
}

pub(crate) fn local_client(timeout: Duration) -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .http1_only()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(timeout)
        .timeout(timeout)
        .pool_max_idle_per_host(0)
        .build()
}

pub(crate) struct Client {
    settings: Operations,
    client: reqwest::Client,
    credential: header::HeaderValue,
}

impl Client {
    pub(crate) fn new(settings: Operations) -> Result<Self, Error> {
        let credential = settings.credential().ok_or(Error::Credential)?;
        let mut credential = header::HeaderValue::from_str(&format!("Bearer {credential}"))
            .map_err(|_| Error::Credential)?;
        credential.set_sensitive(true);
        let client =
            local_client(settings.timeout().saturating_mul(2)).map_err(|_| Error::Unavailable)?;
        Ok(Self {
            settings,
            client,
            credential,
        })
    }

    pub(crate) fn refresh(&self) -> Duration {
        Duration::from_millis(self.settings.refresh_ms)
    }

    async fn get(&self, path: &str, bound: usize) -> Result<Vec<u8>, Error> {
        let mut response = self
            .client
            .get(format!("http://{}{path}", self.settings.listener))
            .header(header::AUTHORIZATION, self.credential.clone())
            .send()
            .await
            .map_err(|_| Error::Unavailable)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(Error::Missing);
        }
        if response.status() != StatusCode::OK
            || response.content_length().is_some_and(|n| n > bound as u64)
        {
            return Err(Error::Unavailable);
        }
        let mut out = Vec::new();
        while let Some(bytes) = response.chunk().await.map_err(|_| Error::Unavailable)? {
            if bytes.len() > bound - out.len() {
                return Err(Error::Unavailable);
            }
            out.extend_from_slice(&bytes);
        }
        Ok(out)
    }

    pub(crate) async fn snapshot(&self) -> Result<Snapshot, Error> {
        let data = self.get("/v1/snapshot", MAX_RESPONSE).await?;
        let snapshot: Snapshot = serde_json::from_slice(&data).map_err(|_| Error::Unavailable)?;
        if snapshot.version != 1 {
            return Err(Error::Unavailable);
        }
        Ok(snapshot)
    }

    pub(crate) async fn inspect(&self, id: &str) -> Result<Inspection, Error> {
        if !replay::request_id(id) {
            return Err(Error::Identifier);
        }
        let bytes = self
            .get(&format!("/v1/requests/{id}"), MAX_RESPONSE)
            .await?;
        serde_json::from_slice(&bytes).map_err(|_| Error::Unavailable)
    }

    pub(crate) async fn export(&self, id: &str) -> Result<replay::Trace, Error> {
        if !replay::request_id(id) {
            return Err(Error::Identifier);
        }
        let bytes = self
            .get(&format!("/v1/requests/{id}/trace"), replay::MAX_BYTES)
            .await?;
        let trace: replay::Trace =
            serde_json::from_slice(&bytes).map_err(|_| Error::Unavailable)?;
        trace.verify().map_err(|_| Error::Unavailable)?;
        Ok(trace)
    }
}
