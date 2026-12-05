use std::{
    collections::BTreeMap,
    error::Error as _,
    io::{self, Write},
    net::SocketAddr,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    Extension, Json, Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::HeaderValue,
    response::Response,
    routing::{get, post},
};
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::json;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, watch},
    task::JoinSet,
    time::{Instant, sleep_until, timeout_at},
};
use tower::ServiceExt;

use crate::{
    admission::{Key, RequestPermits},
    api_error::ApiError,
    auth::authenticate,
    chat::ChatRequest,
    config::{AliasConfig, GatewayConfig, ValidatedConfig},
    downstream::{RequestContext, StreamDeadline},
    failure::FailureKind,
    ledger::{self, Ledger},
    routing::Routing,
    transport::{TransportError, has_media_type},
};

#[derive(Debug, thiserror::Error)]
pub(crate) enum ServeError {
    #[error("Serving requires a complete gateway configuration.")]
    MissingGateway,
    #[error("{0}")]
    Transport(#[from] TransportError),
    #[error("{0}")]
    Ledger(#[from] ledger::Error),
    #[error("Cannot initialize request identifiers.")]
    Random,
    #[error("Cannot bind gateway listener ({0}).")]
    Bind(io::ErrorKind),
    #[error("Cannot accept gateway connection ({0}).")]
    Accept(io::ErrorKind),
    #[error("Cannot manage shutdown signals.")]
    Signals,
    #[error("Cannot write server readiness output.")]
    Output,
}

struct Gateway {
    routing: Routing,
    models: BTreeMap<String, AliasConfig>,
    keys: BTreeMap<String, Key>,
    capacity: Arc<Semaphore>,
    id_prefix: u128,
    request_count: AtomicU64,
    model_created: u64,
}

#[derive(Clone)]
struct RequestScope {
    context: RequestContext,
    permit: Arc<OnceLock<RequestPermits>>,
    shutdown: watch::Receiver<bool>,
}

impl Gateway {
    async fn new(config: GatewayConfig, ledger: Arc<Ledger>) -> Result<Self, ServeError> {
        let keys = ledger
            .bounded(
                Instant::now() + ledger.config.operation_timeout(),
                ledger.active_keys(&config),
            )
            .await?;
        let routing = Routing::new(&config, ledger)?;
        let now = Instant::now();
        let mut id_seed = [0; 16];
        getrandom::fill(&mut id_seed).map_err(|_| ServeError::Random)?;
        Ok(Self {
            routing,
            models: config.models,
            keys: keys
                .into_iter()
                .map(|(id, key)| (id, Key::new(key, now)))
                .collect(),
            capacity: Arc::new(Semaphore::new(config.limits.requests)),
            id_prefix: u128::from_ne_bytes(id_seed),
            request_count: AtomicU64::new(0),
            model_created: unix_seconds(),
        })
    }

    fn authenticate<'a>(&'a self, request: &Request) -> Result<(&'a str, &'a Key), ApiError> {
        authenticate(request.headers(), &self.keys).ok_or(ApiError::Unauthorized)
    }

    fn admit(&self, key: &Key, scope: &RequestScope) -> Result<(), ApiError> {
        let permits = key.admit(&self.capacity, Instant::now())?;
        scope.permit.set(permits).map_err(|_| ApiError::Internal)
    }

    fn request_context(&self) -> RequestContext {
        let index = self.request_count.fetch_add(1, Ordering::Relaxed);
        RequestContext {
            request_id: format!("wb-{:032x}-{index:016x}", self.id_prefix),
            deadline: Instant::now() + self.routing.timeouts.request,
            created: unix_seconds(),
        }
    }
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

async fn models(
    State(gateway): State<Arc<Gateway>>,
    Extension(scope): Extension<RequestScope>,
    request: Request,
) -> Result<Json<serde_json::Value>, ApiError> {
    let (_, key) = gateway.authenticate(&request)?;
    gateway.admit(key, &scope)?;
    let models: Vec<_> = key.config.aliases.iter().map(|alias| json!({
        "id": alias, "object": "model", "created": gateway.model_created, "owned_by": "waybrace"
    })).collect();
    Ok(Json(json!({"object": "list", "data": models})))
}

async fn chat(
    State(gateway): State<Arc<Gateway>>,
    Extension(scope): Extension<RequestScope>,
    request: Request,
) -> Result<Response, ApiError> {
    let (key_id, key) = gateway.authenticate(&request)?;
    if !has_media_type(request.headers(), "application/json") {
        return Err(ApiError::InvalidRequest);
    }
    let limits = gateway.routing.limits;
    let body = timeout_at(
        scope.context.deadline,
        to_bytes(request.into_body(), limits.request_bytes),
    )
    .await
    .map_err(|_| ApiError::RequestTimeout)?
    .map_err(|error| {
        if error
            .source()
            .is_some_and(|error| error.is::<http_body_util::LengthLimitError>())
        {
            ApiError::TooLarge
        } else {
            ApiError::InvalidRequest
        }
    })?;
    let request: ChatRequest =
        serde_json::from_slice(&body).map_err(|_| ApiError::InvalidRequest)?;
    let alias = gateway
        .models
        .get(&request.model)
        .ok_or(ApiError::UnknownModel)?;
    if !key.config.aliases.contains(&request.model) {
        return Err(ApiError::Forbidden);
    }
    let max_tokens = request.output_tokens(alias)?;
    if !gateway
        .routing
        .compatible(alias, &request)
        .map_err(FailureKind::public)?
    {
        return Err(ApiError::InvalidRequest);
    }
    drop(body);
    gateway.admit(key, &scope)?;
    gateway
        .routing
        .response(
            alias,
            &request,
            max_tokens,
            key_id,
            &scope.context,
            scope.shutdown.clone(),
        )
        .await
        .map_err(FailureKind::public)
}

async fn connection(
    stream: TcpStream,
    router: Router,
    gateway: Arc<Gateway>,
    mut shutdown: watch::Receiver<bool>,
) {
    let timeouts = gateway.routing.timeouts;
    // The connection keeps its own reference until Hyper has flushed or dropped
    // the body and the socket, including when downstream stops reading.
    let permit = Arc::new(OnceLock::new());
    let request_permit = permit.clone();
    let (expiry, expires) = watch::channel(None);
    let service_shutdown = shutdown.clone();
    let service = service_fn(move |request| {
        let shutdown = service_shutdown.clone();
        let router = router.clone();
        let request_permit = request_permit.clone();
        let expiry = expiry.clone();
        let context = gateway.request_context();
        async move {
            let mut request = request.map(Body::new);
            let id = HeaderValue::from_str(&context.request_id);
            expiry.send_replace(Some(context.deadline));
            request.extensions_mut().insert(RequestScope {
                context,
                permit: request_permit,
                shutdown,
            });
            let mut response = router.oneshot(request).await?;
            if let Some(deadline) = response.extensions_mut().remove::<StreamDeadline>() {
                expiry.send_replace(Some(deadline.0));
            }
            if let Ok(id) = id {
                response.headers_mut().insert("x-request-id", id);
            }
            Ok::<_, std::convert::Infallible>(response)
        }
    });

    let mut builder = http1::Builder::new();
    builder
        .keep_alive(false)
        .half_close(false)
        .max_headers(48)
        .max_buf_size(16 * 1024)
        .timer(TokioTimer::new())
        .header_read_timeout(timeouts.ingress_header);
    let task = builder.serve_connection(TokioIo::new(stream), service);
    tokio::pin!(task);
    let deadline = connection_expiry(expires);
    tokio::pin!(deadline);
    tokio::select! {
        biased;
        _ = &mut task => {}
        _ = &mut deadline => {}
        _ = async { let _ = shutdown.wait_for(|value| *value).await; } => {
            task.as_mut().graceful_shutdown();
            tokio::select! {
                _ = &mut task => {}
                _ = &mut deadline => {}
            }
        }
    }
    drop(permit);
}

async fn connection_expiry(mut expires: watch::Receiver<Option<Instant>>) {
    loop {
        let deadline = *expires.borrow_and_update();
        if let Some(deadline) = deadline {
            tokio::select! {
                _ = sleep_until(deadline) => return,
                changed = expires.changed() => if changed.is_err() { return; },
            }
        } else if expires.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(unix)]
async fn shutdown_signal() -> Result<(), ServeError> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut interrupt = signal(SignalKind::interrupt()).map_err(|_| ServeError::Signals)?;
    let mut terminate = signal(SignalKind::terminate()).map_err(|_| ServeError::Signals)?;
    tokio::select! {
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
    }
    Ok(())
}

#[cfg(not(unix))]
async fn shutdown_signal() -> Result<(), ServeError> {
    tokio::signal::ctrl_c()
        .await
        .map_err(|_| ServeError::Signals)
}

pub(crate) async fn serve(config: ValidatedConfig) -> Result<(), ServeError> {
    let config_gateway = config.gateway.ok_or(ServeError::MissingGateway)?;
    let ledger = Arc::new(Ledger::open(config.ledger.ok_or(ledger::Error::MissingConfig)?).await?);
    let mut close_deadline = None;
    let result = async {
        let gateway = Arc::new(Gateway::new(config_gateway, ledger.clone()).await?);
        let listener = TcpListener::bind(config.listener)
            .await
            .map_err(|error| ServeError::Bind(error.kind()))?;
        serve_bound(listener, config.listener, gateway, &mut close_deadline).await
    }
    .await;
    if let Ok(ledger) = Arc::try_unwrap(ledger) {
        match close_deadline {
            Some(deadline) => ledger.close_by(deadline).await,
            None => ledger.close().await,
        }
    }
    result
}

async fn serve_bound(
    listener: TcpListener,
    address: SocketAddr,
    gateway: Arc<Gateway>,
    close_deadline: &mut Option<Instant>,
) -> Result<(), ServeError> {
    let timeouts = gateway.routing.timeouts;
    let ingress = gateway.routing.limits.ingress;
    let router = Router::new()
        .route(
            "/v1/models",
            get(models).head(|| async { ApiError::Method }),
        )
        .route("/v1/chat/completions", post(chat))
        .fallback(|| async { ApiError::NotFound })
        .method_not_allowed_fallback(|| async { ApiError::Method })
        .with_state(gateway.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut tasks = JoinSet::new();
    let signal = shutdown_signal();
    tokio::pin!(signal);
    // Register signals before announcing that the server is ready.
    tokio::select! {
        biased;
        result = &mut signal => return result,
        ready = async {
            let mut stdout = io::stdout().lock();
            writeln!(stdout, "Listening on {address}.").and_then(|()| stdout.flush())
        } => ready.map_err(|_| ServeError::Output)?,
    }
    let result = loop {
        tokio::select! {
            biased;
            result = &mut signal => break result,
            _ = tasks.join_next(), if !tasks.is_empty() => {}
            accepted = listener.accept(), if tasks.len() < ingress => {
                match accepted {
                    Ok((stream, _)) => {
                        tasks.spawn(connection(stream, router.clone(), gateway.clone(), shutdown_rx.clone()));
                    }
                    Err(error) => break Err(ServeError::Accept(error.kind())),
                }
            }
        }
    };
    drop(listener);
    shutdown_tx.send_replace(true);
    let deadline = Instant::now() + timeouts.shutdown;
    *close_deadline = Some(deadline);
    drain(tasks, deadline).await;
    result
}

async fn drain(mut tasks: JoinSet<()>, deadline: Instant) {
    if timeout_at(deadline, async {
        while tasks.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn watchdog_takes_the_streaming_attempt_deadline() {
        let (tx, rx) = watch::channel(None);
        let start = Instant::now();
        let watchdog = tokio::spawn(connection_expiry(rx));
        tx.send_replace(Some(start + Duration::from_secs(30)));
        tokio::time::advance(Duration::from_secs(2)).await;
        tx.send_replace(Some(start + Duration::from_secs(5)));
        watchdog.await.unwrap();
        assert_eq!(Instant::now() - start, Duration::from_secs(5));
    }
}
