use std::time::{Duration, SystemTime};

use axum::body::Bytes;
use axum::http::{Request, Response, header};
use opentelemetry::{
    InstrumentationScope, KeyValue,
    trace::{SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceId, TraceState},
};
use opentelemetry_http::{HttpClient, HttpError};
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::{
    Resource,
    trace::{SpanData, SpanExporter as _},
};
use tokio::{sync::mpsc, time::timeout};

use super::{config::Otlp, metrics::Metrics, replay::Delivery, store::Workers};

#[derive(Debug)]
struct LocalClient {
    client: reqwest::Client,
    endpoint: reqwest::Url,
}

#[async_trait::async_trait]
impl HttpClient for LocalClient {
    async fn send_bytes(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
        // The SDK accepts ambient OTEL headers. Build our own request with
        // the validated destination and the single supported media type.
        let response = self
            .client
            .post(self.endpoint.clone())
            .header(header::CONTENT_TYPE, "application/x-protobuf")
            .body(request.into_body())
            .send()
            .await?;
        // A collector cannot make us buffer its diagnostic response body.
        Ok(Response::builder()
            .status(response.status())
            .body(Bytes::new())?)
    }
}

pub(super) struct Export {
    queue: mpsc::Sender<SpanData>,
    drop: prometheus::IntCounterVec,
    sample_every: u32,
}

pub(super) fn start(cfg: &Otlp, metrics: &Metrics, workers: &mut Workers) -> Result<Export, ()> {
    let deadline = Duration::from_millis(cfg.timeout_ms);
    let client = LocalClient {
        endpoint: cfg.endpoint.parse().map_err(|_| ())?,
        client: super::api::local_client(deadline).map_err(|_| ())?,
    };
    let mut exporter = SpanExporter::builder()
        .with_http()
        .with_http_client(client)
        .with_endpoint(&cfg.endpoint)
        .with_protocol(Protocol::HttpBinary)
        .with_timeout(deadline)
        .build()
        .map_err(|_| ())?;
    exporter.set_resource(
        &Resource::builder_empty()
            .with_service_name("waybrace")
            .build(),
    );

    let (queue, mut rx) = mpsc::channel(cfg.queue);
    let drop = metrics.dropped.clone();
    let rejected = drop.clone();
    let max_batch = cfg.batch;
    workers.spawn(move |mut stop| async move {
        let mut closing = false;
        loop {
            let first = if closing {
                rx.recv().await
            } else {
                tokio::select! {
                    biased;
                    _ = stop.changed() => {
                        rx.close();
                        closing = true;
                        rx.recv().await
                    }
                    span = rx.recv() => span,
                }
            };
            let Some(first) = first else { break };
            let mut batch = Vec::with_capacity(max_batch);
            batch.push(first);
            while batch.len() < max_batch {
                let Ok(span) = rx.try_recv() else { break };
                batch.push(span);
            }
            let count = batch.len() as u64;
            if !timeout(deadline, exporter.export(batch))
                .await
                .is_ok_and(|r| r.is_ok())
            {
                rejected.with_label_values(&["export_failed"]).inc_by(count);
            }
        }
        let _ = exporter.shutdown_with_timeout(deadline);
    });
    Ok(Export {
        queue,
        drop,
        sample_every: cfg.sample_every,
    })
}

impl Export {
    pub(super) fn request(&self, id: &str, outcome: Delivery, duration: Duration) {
        let Some(index) = id
            .rsplit('-')
            .next()
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
        else {
            return;
        };
        if index % u64::from(self.sample_every) != 0 {
            return;
        }
        let Ok(permit) = self.queue.try_reserve() else {
            self.drop.with_label_values(&["export_queue"]).inc();
            return;
        };
        let mut trace_id = [0; 16];
        let mut span_id = [0; 8];
        if getrandom::fill(&mut trace_id).is_err() || getrandom::fill(&mut span_id).is_err() {
            self.drop.with_label_values(&["export_identity"]).inc();
            return;
        }
        let end_time = SystemTime::now();
        permit.send(SpanData {
            span_context: SpanContext::new(
                TraceId::from_bytes(trace_id),
                SpanId::from_bytes(span_id),
                TraceFlags::SAMPLED,
                false,
                TraceState::default(),
            ),
            parent_span_id: SpanId::INVALID,
            parent_span_is_remote: false,
            span_kind: SpanKind::Server,
            name: "waybrace.request".into(),
            start_time: end_time.checked_sub(duration).unwrap_or(end_time),
            end_time,
            attributes: vec![
                KeyValue::new("request_id", id.to_owned()),
                KeyValue::new("delivery", outcome.code()),
            ],
            dropped_attributes_count: 0,
            events: Default::default(),
            links: Default::default(),
            status: Status::Unset,
            instrumentation_scope: InstrumentationScope::builder("waybrace").build(),
        });
    }
}
