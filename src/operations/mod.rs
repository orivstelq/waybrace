pub(crate) mod api;
pub(crate) mod config;
mod export;
pub(crate) mod logs;
mod metrics;
pub(crate) mod replay;
mod store;
pub(crate) mod top;

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::{sync::mpsc, time::Instant};

use crate::{
    breaker::{Outcome, Stage},
    failure::FailureKind,
};
use metrics::{Metrics, observe};
use replay::{Delivery, Event, Evidence, Financial, Trace};

const TARGET: &str = "waybrace::operational";

pub(crate) struct Telemetry {
    pub(crate) started: Instant,
    pub(crate) metrics: Metrics,
    writer: Option<mpsc::Sender<Trace>>,
    export: Option<export::Export>,
}

impl Telemetry {
    pub(crate) fn new(
        settings: &config::Settings,
        database: &crate::ledger::Ledger,
    ) -> Result<(Arc<Self>, store::Workers), prometheus::Error> {
        let metrics = Metrics::new()?;
        let mut workers = store::Workers::default();
        let writer = settings
            .operations
            .as_ref()
            .and_then(|o| o.records)
            .map(|cfg| store::start(database, cfg, &metrics, &mut workers));
        let export = settings
            .otlp
            .as_ref()
            .and_then(|cfg| export::start(cfg, &metrics, &mut workers).ok());
        if settings.otlp.is_some() && export.is_none() {
            metrics.dropped.with_label_values(&["export_setup"]).inc();
        }
        Ok((
            Arc::new(Self {
                started: Instant::now(),
                metrics,
                writer,
                export,
            }),
            workers,
        ))
    }

    pub(crate) fn queue_depth(&self) -> Option<usize> {
        self.writer
            .as_ref()
            .map(|q| q.max_capacity() - q.capacity())
    }

    pub(crate) fn drop_counts(&self) -> std::collections::BTreeMap<String, u64> {
        use prometheus::core::Collector;
        self.metrics
            .dropped
            .collect()
            .into_iter()
            .flat_map(|family| {
                family
                    .get_metric()
                    .iter()
                    .filter_map(|metric| {
                        Some((
                            metric.get_label().first()?.value().to_owned(),
                            metric.get_counter().get_value() as u64,
                        ))
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    pub(crate) fn records_enabled(&self) -> bool {
        self.writer.is_some()
    }

    pub(crate) fn breaker_transition(&self, target: &str, stage: Stage) {
        self.metrics
            .transitions
            .with_label_values(&[stage.code()])
            .inc();
        tracing::info!(target: TARGET, event = "breaker_transition", target_id = target, breaker_state = stage.code());
    }
}

pub(crate) struct RequestObservation {
    telemetry: Arc<Telemetry>,
    started: Instant,
    request_id: String,
    trace: Mutex<Option<Trace>>,
    admitted: AtomicBool,
    streaming: AtomicBool,
    committed: AtomicBool,
    stream_error: AtomicBool,
    stream_terminal: AtomicBool,
}

pub(crate) struct ConnectionObservation {
    request: Arc<Mutex<Option<Arc<RequestObservation>>>>,
    outcome: Delivery,
}

impl ConnectionObservation {
    pub(crate) fn new(request: Arc<Mutex<Option<Arc<RequestObservation>>>>) -> Self {
        Self {
            request,
            outcome: Delivery::Interrupted,
        }
    }

    pub(crate) fn outcome(&mut self, outcome: Delivery) {
        self.outcome = outcome;
    }
}

impl Drop for ConnectionObservation {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.request.lock()
            && let Some(request) = slot.take()
        {
            request.finish(self.outcome);
        }
    }
}

impl RequestObservation {
    pub(crate) fn new(telemetry: Arc<Telemetry>, request_id: String, started: Instant) -> Self {
        Self {
            telemetry,
            started,
            request_id,
            trace: Mutex::new(None),
            admitted: AtomicBool::new(false),
            streaming: AtomicBool::new(false),
            committed: AtomicBool::new(false),
            stream_error: AtomicBool::new(false),
            stream_terminal: AtomicBool::new(false),
        }
    }

    pub(crate) fn authenticated(&self) {
        self.telemetry.metrics.authenticated.inc();
    }

    pub(crate) fn admitted(&self) {
        if !self.admitted.swap(true, Ordering::Relaxed) {
            self.telemetry.metrics.requests.inc();
        }
    }

    pub(crate) fn begin_trace(&self, make: impl FnOnce() -> Trace) {
        if self.telemetry.records_enabled()
            && let Ok(mut trace) = self.trace.lock()
        {
            *trace = Some(make());
        }
    }

    pub(crate) fn event(&self, make: impl FnOnce() -> Event) {
        if self.telemetry.records_enabled()
            && let Ok(mut slot) = self.trace.lock()
            && let Some(trace) = slot.as_mut()
        {
            trace.push(make());
        }
    }

    pub(crate) fn decision(&self, target: &str, choice: replay::Choice) {
        tracing::debug!(target: TARGET, event = "routing_decision", request_id = %self.request_id,
            target_id = target, decision = choice.code());
    }

    pub(crate) fn headers(&self, status: u16, stream: bool) {
        self.committed.store(true, Ordering::Relaxed);
        if status >= 400 {
            self.telemetry
                .metrics
                .rejected
                .with_label_values(&[if status < 500 { "client" } else { "server" }])
                .inc();
        }
        if stream {
            self.telemetry.metrics.streams.inc();
            self.streaming.store(true, Ordering::Relaxed);
        }
        if let Ok(mut slot) = self.trace.lock()
            && let Some(trace) = slot.as_mut()
        {
            trace.committed = true;
            trace.http_status = Some(status);
        }
        tracing::info!(target: TARGET, event = "downstream_headers", request_id = %self.request_id, http_status = status);
    }

    pub(crate) fn stream_terminal(&self) {
        self.stream_terminal.store(true, Ordering::Relaxed);
    }

    pub(crate) fn stream_error(&self) {
        self.stream_error.store(true, Ordering::Relaxed);
    }

    fn finish(&self, outcome: Delivery) {
        let committed = self.committed.load(Ordering::Relaxed);
        let outcome = match outcome {
            _ if self.stream_error.load(Ordering::Relaxed) => Delivery::Failed,
            Delivery::Finished
                if !committed
                    || self.streaming.load(Ordering::Relaxed)
                        && !self.stream_terminal.load(Ordering::Relaxed) =>
            {
                Delivery::Interrupted
            }
            other => other,
        };
        let duration = self.started.elapsed();
        if self.admitted.load(Ordering::Relaxed) {
            self.telemetry.metrics.requests.dec();
        }
        if self.streaming.load(Ordering::Relaxed) {
            self.telemetry.metrics.streams.dec();
        }
        if matches!(
            outcome,
            Delivery::Deadline | Delivery::Interrupted | Delivery::Shutdown
        ) {
            self.telemetry.metrics.cancellations.inc();
        }
        observe(&self.telemetry.metrics.request_time, duration);
        tracing::info!(target: TARGET, event = "downstream_delivery", request_id = %self.request_id,
            delivery = outcome.code(), duration_ns = replay::nanos(duration));
        if let Some(export) = &self.telemetry.export {
            export.request(&self.request_id, outcome, duration);
        }
        if let (Some(writer), Ok(mut slot)) = (&self.telemetry.writer, self.trace.lock())
            && let Some(mut trace) = slot.take()
        {
            trace.delivery = Some(outcome);
            if writer.try_send(trace).is_err() {
                self.telemetry
                    .metrics
                    .dropped
                    .with_label_values(&["record_queue"])
                    .inc();
            }
        }
    }

    pub(crate) fn dispatch(
        &self,
        target: &str,
        provider: &str,
        ordinal: usize,
        retry: bool,
        fallback: bool,
    ) {
        self.event(|| Event::Stage {
            ordinal,
            phase: replay::Phase::Sending,
        });
        self.telemetry.metrics.dispatches.inc();
        self.telemetry.metrics.attempts.inc();
        if retry {
            self.telemetry.metrics.retries.inc();
        }
        if fallback {
            self.telemetry.metrics.fallbacks.inc();
        }
        tracing::info!(target: TARGET, event = "upstream_dispatch", request_id = %self.request_id,
            attempt_id = %crate::ledger::attempt_id(&self.request_id, ordinal), target_id = target, provider, ordinal);
    }

    pub(crate) fn attempt_end(
        &self,
        target: &str,
        ordinal: usize,
        outcome: Outcome,
        ended: Duration,
        elapsed: Option<Duration>,
        provider_ok: bool,
    ) {
        self.event(|| Event::AttemptEnd {
            at_ns: replay::nanos(ended),
            ordinal,
            outcome,
        });
        if let Some(elapsed) = elapsed {
            self.telemetry.metrics.attempts.dec();
            observe(&self.telemetry.metrics.attempt_time, elapsed);
            if let Outcome::Failed(failure) = outcome
                && !provider_ok
            {
                self.telemetry
                    .metrics
                    .failures
                    .with_label_values(&[failure.kind.code()])
                    .inc();
                self.telemetry
                    .metrics
                    .target_failures
                    .with_label_values(&[target])
                    .inc();
            }
        }
        let result = match outcome {
            Outcome::Succeeded => "succeeded",
            Outcome::Failed(f) => f.kind.code(),
        };
        tracing::info!(target: TARGET, event = "attempt_end", request_id = %self.request_id, target_id = target, ordinal, outcome = result);
    }

    pub(crate) fn first_event(&self, target: &str, elapsed: Duration) {
        observe(&self.telemetry.metrics.first_event, elapsed);
        observe(
            &self
                .telemetry
                .metrics
                .target_first_event
                .with_label_values(&[target]),
            elapsed,
        );
    }

    pub(crate) fn provider_completed(&self, ordinal: usize) {
        self.event(|| Event::ProviderCompleted { ordinal });
        tracing::info!(target: TARGET, event = "provider_completed", request_id = %self.request_id, ordinal);
    }

    pub(crate) fn accounting(&self, ordinal: usize, state: Financial, evidence: Evidence) {
        self.event(|| Event::Accounting {
            ordinal,
            state,
            evidence,
        });
        use Financial::*;
        let state = match state {
            Settled => "settled",
            Uncertain => "uncertain",
            Failed => {
                self.telemetry.metrics.settlement_failures.inc();
                tracing::warn!(target: TARGET, event = "settlement_failure", request_id = %self.request_id, ordinal);
                "failed"
            }
        };
        let kind = match evidence {
            Evidence::Unknown => "unknown",
            Evidence::Partial => "partial",
            Evidence::Reported => "reported",
        };
        self.telemetry
            .metrics
            .usage
            .with_label_values(&[kind])
            .inc();
        tracing::info!(target: TARGET, event = "attempt_accounting", request_id = %self.request_id,
            ordinal, accounting_state = state, evidence = kind);
    }

    pub(crate) fn breaker_transition(&self, target: &str, stage: Stage) {
        self.telemetry.breaker_transition(target, stage);
    }

    pub(crate) fn denial(&self, failure: FailureKind) {
        if failure == FailureKind::Budget {
            self.telemetry.metrics.budget_denials.inc();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RoutingPolicy;

    #[test]
    fn full_record_queue_drops_only_the_new_record() {
        let (sender, mut receiver) = mpsc::channel(1);
        let telemetry = Arc::new(Telemetry {
            started: Instant::now(),
            metrics: Metrics::new().unwrap(),
            writer: Some(sender),
            export: None,
        });
        for ordinal in [1, 2] {
            let id = format!("wb-{}-{ordinal:016x}", "a".repeat(32));
            let observation =
                RequestObservation::new(telemetry.clone(), id.clone(), Instant::now());
            observation.begin_trace(|| {
                Trace::new(
                    id,
                    "demo".into(),
                    vec![],
                    RoutingPolicy::default(),
                    Duration::from_secs(1),
                )
            });
            observation.finish(Delivery::Interrupted);
        }
        assert_eq!(
            telemetry
                .metrics
                .dropped
                .with_label_values(&["record_queue"])
                .get(),
            1
        );
        assert!(receiver.try_recv().unwrap().request_id.ends_with("0001"));
        assert!(receiver.try_recv().is_err());
    }
}
