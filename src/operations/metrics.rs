use std::time::Duration;

use prometheus::{
    Encoder, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts,
    Registry, TextEncoder,
};
use serde::{Deserialize, Serialize};

pub(crate) const BUCKETS: [f64; 10] = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0, 30.0];

macro_rules! register {
    ($registry:expr, $metric:expr) => {{
        let metric = $metric?;
        $registry.register(Box::new(metric.clone()))?;
        metric
    }};
}

pub(crate) struct Metrics {
    registry: Registry,
    pub(crate) authenticated: IntCounter,
    pub(crate) rejected: IntCounterVec,
    pub(crate) dispatches: IntCounter,
    pub(crate) failures: IntCounterVec,
    pub(crate) target_failures: IntCounterVec,
    pub(crate) retries: IntCounter,
    pub(crate) fallbacks: IntCounter,
    pub(crate) transitions: IntCounterVec,
    pub(crate) budget_denials: IntCounter,
    pub(crate) usage: IntCounterVec,
    pub(crate) settlement_failures: IntCounter,
    pub(crate) cancellations: IntCounter,
    pub(crate) dropped: IntCounterVec,
    pub(crate) requests: IntGauge,
    pub(crate) streams: IntGauge,
    pub(crate) attempts: IntGauge,
    pub(crate) capacity: IntGaugeVec,
    pub(crate) breakers: IntGaugeVec,
    pub(crate) queue: IntGauge,
    pub(crate) request_time: Histogram,
    pub(crate) attempt_time: Histogram,
    pub(crate) first_event: Histogram,
    pub(crate) target_first_event: prometheus::HistogramVec,
}

impl Metrics {
    pub(crate) fn new() -> Result<Self, prometheus::Error> {
        let r = Registry::new();
        macro_rules! make {
            ($kind:ident, $name:literal, $help:literal) => {
                register!(r, $kind::new(concat!("waybrace_", $name), $help))
            };
            ($kind:ident, $name:literal, $help:literal, $label:literal) => {
                register!(
                    r,
                    $kind::new(Opts::new(concat!("waybrace_", $name), $help), &[$label])
                )
            };
        }
        let hist = |name, help| {
            Histogram::with_opts(HistogramOpts::new(name, help).buckets(BUCKETS.into()))
        };
        Ok(Self {
            authenticated: make!(
                IntCounter,
                "authenticated_requests_total",
                "Requests with accepted gateway credentials"
            ),
            rejected: make!(
                IntCounterVec,
                "rejected_requests_total",
                "Error response headers handed to the data-plane transport",
                "class"
            ),
            dispatches: make!(
                IntCounter,
                "upstream_dispatches_total",
                "Outbound HTTP executions after durable dispatch marking"
            ),
            failures: make!(
                IntCounterVec,
                "upstream_failures_total",
                "Classified failures of started upstream attempts",
                "failure"
            ),
            target_failures: make!(
                IntCounterVec,
                "target_failures_total",
                "Failures of started attempts per configured target",
                "target"
            ),
            retries: make!(
                IntCounter,
                "retries_total",
                "Actual outbound dispatches retrying the previous target"
            ),
            fallbacks: make!(
                IntCounter,
                "fallbacks_total",
                "Actual outbound dispatches after moving to a later route"
            ),
            transitions: make!(
                IntCounterVec,
                "breaker_transitions_total",
                "Actual circuit breaker phase transitions",
                "to"
            ),
            budget_denials: make!(
                IntCounter,
                "budget_denials_total",
                "Failed financial budget admissions"
            ),
            usage: make!(
                IntCounterVec,
                "usage_evidence_total",
                "End-of-attempt accounting evidence categories",
                "kind"
            ),
            settlement_failures: make!(
                IntCounter,
                "settlement_failures_total",
                "Failed ledger finalization operations"
            ),
            cancellations: make!(
                IntCounter,
                "cancellations_total",
                "Request connections interrupted during handling or delivery"
            ),
            dropped: make!(
                IntCounterVec,
                "telemetry_dropped_total",
                "Dropped operational records or spans",
                "reason"
            ),
            requests: make!(
                IntGauge,
                "active_requests",
                "Admitted requests through connection teardown"
            ),
            streams: make!(
                IntGauge,
                "active_streams",
                "SSE streams from header handoff through connection teardown"
            ),
            attempts: make!(
                IntGauge,
                "active_upstream_attempts",
                "HTTP executions still owned by an attempt"
            ),
            capacity: make!(
                IntGaugeVec,
                "concurrency_capacity",
                "Configured request or target attempt capacity",
                "scope"
            ),
            breakers: make!(
                IntGaugeVec,
                "breaker_state",
                "0 closed, 1 open, 2 half-open, -1 unavailable",
                "target"
            ),
            queue: make!(
                IntGauge,
                "operational_queue_depth",
                "Operational queue entries waiting to be written"
            ),
            request_time: register!(
                r,
                hist(
                    "waybrace_request_duration_seconds",
                    "Time from HTTP headers received to connection teardown"
                )
            ),
            attempt_time: register!(
                r,
                hist(
                    "waybrace_attempt_duration_seconds",
                    "Time from upstream HTTP execution start to attempt outcome"
                )
            ),
            first_event: register!(
                r,
                hist(
                    "waybrace_first_event_seconds",
                    "Observed time to first meaningful upstream event or nonstream completion"
                )
            ),
            target_first_event: register!(
                r,
                prometheus::HistogramVec::new(
                    HistogramOpts::new(
                        "waybrace_target_first_event_seconds",
                        "Observed first event duration per target"
                    )
                    .buckets(BUCKETS.into()),
                    &["target"]
                )
            ),
            registry: r,
        })
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, prometheus::Error> {
        let mut bytes = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut bytes)?;
        Ok(bytes)
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Latency {
    pub(crate) observations: u64,
    pub(crate) mean_ms: Option<f64>,
}

impl Latency {
    pub(crate) fn from(hist: &Histogram) -> Self {
        let count = hist.get_sample_count();
        Self {
            observations: count,
            mean_ms: (count != 0).then(|| hist.get_sample_sum() * 1000.0 / count as f64),
        }
    }
}

pub(crate) fn observe(hist: &Histogram, duration: Duration) {
    hist.observe(duration.as_secs_f64());
}
