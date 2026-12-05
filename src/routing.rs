use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, sleep_until},
};

use crate::{
    breaker::{Admission, Breaker, Outcome},
    chat::ChatRequest,
    config::{AliasConfig, GatewayConfig, Limits, RoutingPolicy, TargetConfig, TargetId, Timeouts},
    downstream::{self, Identity, Prepared},
    failure::{Failure, FailureKind as F},
    ledger::{self, Account, Ledger, Reservation},
    operations::{
        RequestObservation,
        replay::{self, Candidate, Choice, Event, Phase, Trace},
    },
    provider::{ProviderKind, StreamEvent, StreamReader, UsageEvidence},
    transport::{Destination, Transport, TransportError},
};

struct Target {
    name: String,
    kind: ProviderKind,
    destination: Destination,
    attempts: u8,
    max_capacity: usize,
    capacity: Arc<Semaphore>,
    breaker: Arc<Breaker>,
}

impl Target {
    fn new(config: &TargetConfig) -> Result<Self, TransportError> {
        Ok(Self {
            name: config.name.clone(),
            kind: config.kind,
            destination: Destination::new(config)?,
            attempts: config.attempts,
            max_capacity: config.concurrency,
            capacity: Arc::new(Semaphore::new(config.concurrency)),
            breaker: Arc::new(Breaker::new(config.breaker)),
        })
    }
}

struct WireRequest {
    payload: Vec<u8>,
    streaming: bool,
    fallback: bool,
}

pub(crate) struct Routing {
    ledger: Arc<Ledger>,
    targets: Vec<Target>,
    transport: Transport,
    policy: RoutingPolicy,
    pub(crate) limits: Limits,
    pub(crate) timeouts: Timeouts,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AttemptId {
    pub(crate) target: TargetId,
    pub(crate) ordinal: usize,
}

pub(crate) struct Record {
    pub(crate) id: AttemptId,
    pub(crate) outcome: Outcome,
    pub(crate) ended: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Availability {
    Ready,
    Open,
    Saturated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    Dispatch(AttemptId),
    WaitUntil(Duration),
    Skip(Availability),
    Advance,
    Stop(F),
}

pub(crate) struct DecisionInput<'a> {
    pub(crate) policy: RoutingPolicy,
    pub(crate) target: TargetId,
    pub(crate) target_cap: u8,
    pub(crate) availability: Availability,
    pub(crate) history: &'a [Record],
    pub(crate) now: Duration,
    pub(crate) deadline: Duration,
}

pub(crate) fn decide(input: DecisionInput<'_>) -> Decision {
    let DecisionInput {
        policy,
        target,
        target_cap,
        availability,
        history,
        now,
        deadline,
    } = input;
    if now >= deadline {
        return Decision::Stop(F::Timeout);
    }
    if history.len() >= usize::from(policy.max_attempts) {
        return Decision::Stop(last_failure(history, F::Saturated));
    }
    let here = history
        .iter()
        .rev()
        .take_while(|record| record.id.target == target);
    if let Some(previous) = here.clone().next() {
        let Outcome::Failed(error) = previous.outcome else {
            return Decision::Stop(F::Internal);
        };
        if error.kind.stops_routing() {
            return Decision::Stop(error.kind);
        }
        let attempts_here = here.count();
        if !error.kind.retryable() || attempts_here >= usize::from(target_cap) {
            return Decision::Advance;
        }
        if availability != Availability::Ready {
            return Decision::Skip(availability);
        }
        // A validated target permits at most eight attempts. Keep arithmetic
        // checked so corrupted inputs cannot turn a cap into instant retries.
        let multiplier = 1_u32.checked_shl(attempts_here.saturating_sub(1).min(31) as u32);
        let base = multiplier
            .and_then(|factor| policy.initial_delay.checked_mul(factor))
            .unwrap_or(policy.max_delay)
            .min(policy.max_delay);
        let hint = error
            .retry_after
            .filter(|hint| *hint <= policy.max_delay)
            .filter(|hint| {
                previous
                    .ended
                    .checked_add(*hint)
                    .is_some_and(|until| until < deadline)
            });
        let Some(until) = previous
            .ended
            .checked_add(base.max(hint.unwrap_or_default()))
        else {
            return Decision::Advance;
        };
        if until >= deadline {
            return Decision::Advance;
        }
        if until > now {
            return Decision::WaitUntil(until);
        }
    } else if availability != Availability::Ready {
        return Decision::Skip(availability);
    }
    Decision::Dispatch(AttemptId {
        target,
        ordinal: history.last().map_or(1, |record| record.id.ordinal + 1),
    })
}

fn last_failure(history: &[Record], fallback: F) -> F {
    history
        .iter()
        .rev()
        .find_map(|record| match record.outcome {
            Outcome::Failed(failure) => Some(failure.kind),
            Outcome::Succeeded => None,
        })
        .unwrap_or(fallback)
}

pub(crate) struct Attempt {
    id: AttemptId,
    breaker: Arc<Breaker>,
    admission: Option<Admission>,
    _permit: OwnedSemaphorePermit,
    history: Vec<Record>,
    base: Instant,
    observer: Option<Arc<RequestObservation>>,
    target: String,
    started: Option<Instant>,
    provider_ok: bool,
    finished: bool,
}

impl Attempt {
    fn record(&mut self, outcome: Outcome) {
        if self.finished {
            return;
        }
        self.finished = true;
        let ended = Instant::now();
        self.apply_breaker(outcome, ended);
        let logical = ended.saturating_duration_since(self.base);
        if let Some(observation) = &self.observer {
            observation.attempt_end(
                &self.target,
                self.id.ordinal,
                outcome,
                logical,
                self.started
                    .map(|start| ended.saturating_duration_since(start)),
                self.provider_ok,
            );
        }
        self.history.push(Record {
            id: self.id,
            outcome,
            ended: logical,
        });
    }

    fn apply_breaker(&mut self, outcome: Outcome, now: Instant) {
        if let Some(admission) = self.admission.take()
            && let Some(stage) = self.breaker.apply(admission, outcome, now)
            && let Some(observation) = &self.observer
        {
            observation.breaker_transition(&self.target, stage);
        }
    }

    pub(crate) fn provider_succeeded(&mut self) {
        self.provider_ok = true;
        self.apply_breaker(Outcome::Succeeded, Instant::now());
        if let Some(observation) = &self.observer {
            observation.provider_completed(self.id.ordinal);
        }
    }

    fn dispatch(&mut self, fallback: bool, provider: &'static str) {
        self.started = Some(Instant::now());
        if let Some(observation) = &self.observer {
            let retry = self
                .history
                .last()
                .is_some_and(|record| record.id.target == self.id.target);
            observation.dispatch(
                &self.target,
                provider,
                self.id.ordinal,
                retry,
                fallback && !retry,
            );
        }
    }

    fn first_event(&self) {
        if let (Some(observation), Some(started)) = (&self.observer, self.started) {
            observation.first_event(&self.target, started.elapsed());
        }
    }

    fn finish(mut self, outcome: Outcome) -> Vec<Record> {
        self.record(outcome);
        std::mem::take(&mut self.history)
    }

    pub(crate) fn complete(mut self, outcome: Outcome) {
        self.record(outcome);
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        // A connection watchdog can tear down a backpressured body that
        // never observed an upstream timeout. Only a classified upstream
        // failure qualifies, so treat an unfinished drop as inconclusive.
        self.record(Outcome::Failed(F::Cancelled.into()));
    }
}

impl Routing {
    pub(crate) fn new(config: &GatewayConfig, ledger: Arc<Ledger>) -> Result<Self, TransportError> {
        let targets = config
            .targets
            .iter()
            .map(Target::new)
            .collect::<Result<_, _>>()?;
        Ok(Self {
            ledger,
            targets,
            transport: Transport::new(config.limits, config.timeouts)?,
            policy: config.routing,
            limits: config.limits,
            timeouts: config.timeouts,
        })
    }

    pub(crate) fn target_views(
        &self,
    ) -> impl Iterator<
        Item = (
            &str,
            &'static str,
            usize,
            usize,
            Option<crate::breaker::Snapshot>,
        ),
    > {
        self.targets.iter().map(|target| {
            let breaker = target
                .breaker
                .observe(Instant::now())
                .ok()
                .map(|(_, state)| state);
            (
                target.name.as_str(),
                target.kind.code(),
                target.max_capacity,
                target
                    .max_capacity
                    .saturating_sub(target.capacity.available_permits()),
                breaker,
            )
        })
    }

    pub(crate) fn compatible(&self, alias: &AliasConfig, request: &ChatRequest) -> Result<bool, F> {
        for route in &alias.routes {
            let target = self.targets.get(route.target.0).ok_or(F::Internal)?;
            if !target.kind.compatible(request) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(crate) async fn response(
        &self,
        alias: &AliasConfig,
        request: &ChatRequest,
        max_tokens: u32,
        key_id: &str,
        context: &downstream::RequestContext,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<axum::response::Response, F> {
        let observer = context.observation.as_ref();
        let logical_deadline = context.deadline.saturating_duration_since(context.started);
        if let Some(observation) = observer {
            observation.begin_trace(|| {
                Trace::new(
                    context.request_id.clone(),
                    request.model.clone(),
                    alias
                        .routes
                        .iter()
                        .filter_map(|route| self.targets.get(route.target.0))
                        .map(|target| Candidate {
                            target: target.name.clone(),
                            cap: target.attempts,
                        })
                        .collect(),
                    self.policy,
                    logical_deadline,
                )
            });
        }
        let event = |make: &dyn Fn() -> Event| {
            if let Some(observation) = observer {
                observation.event(make);
            }
        };
        let mut history = Vec::with_capacity(usize::from(self.policy.max_attempts));
        let mut skipped = F::Saturated;
        let identity = Identity::new(context, &request.model);
        for (route_index, route) in alias.routes.iter().enumerate() {
            let target = self.targets.get(route.target.0).ok_or(F::Internal)?;
            loop {
                if *shutdown.borrow() {
                    return Err(F::Cancelled);
                }
                let now = Instant::now();
                let (available, breaker) = target.breaker.observe(now)?;
                let availability = if !available {
                    Availability::Open
                } else if target.capacity.available_permits() == 0 {
                    Availability::Saturated
                } else {
                    Availability::Ready
                };
                let logical_now = now.saturating_duration_since(context.started);
                let decision = decide(DecisionInput {
                    policy: self.policy,
                    target: route.target,
                    target_cap: target.attempts,
                    availability,
                    history: &history,
                    now: logical_now,
                    deadline: logical_deadline,
                });
                let choice = Choice::of(decision);
                if let Some(observation) = observer {
                    observation.decision(&target.name, choice);
                    observation.event(|| Event::Decision {
                        at_ns: replay::nanos(logical_now),
                        target: target.name.clone(),
                        available: availability,
                        breaker,
                        result: choice,
                    });
                }
                let id = match decision {
                    Decision::Dispatch(id) => id,
                    Decision::WaitUntil(until) => {
                        tokio::select! {
                            biased;
                            _ = shutdown.changed() => return Err(F::Cancelled),
                            _ = sleep_until(context.started + until) => {}
                        }
                        continue;
                    }
                    Decision::Advance => break,
                    Decision::Skip(reason) => {
                        skipped = if reason == Availability::Open {
                            F::Open
                        } else {
                            F::Saturated
                        };
                        break;
                    }
                    Decision::Stop(reason) => return Err(reason),
                };
                let Ok(permit) = target.capacity.clone().try_acquire_owned() else {
                    event(&|| Event::Stage {
                        ordinal: id.ordinal,
                        phase: Phase::CapacityUnavailable,
                    });
                    skipped = F::Saturated;
                    break;
                };
                event(&|| Event::Stage {
                    ordinal: id.ordinal,
                    phase: Phase::CapacityAcquired,
                });
                let now = Instant::now();
                if now >= context.deadline {
                    return Err(F::Timeout);
                }
                if *shutdown.borrow() {
                    return Err(F::Cancelled);
                }
                let admission = match target.breaker.admit(now) {
                    Ok(admission) => admission,
                    Err(F::Open) => {
                        event(&|| Event::Stage {
                            ordinal: id.ordinal,
                            phase: Phase::BreakerRejected,
                        });
                        skipped = F::Open;
                        break;
                    }
                    Err(other) => return Err(other),
                };
                event(&|| Event::BreakerAdmission {
                    ordinal: id.ordinal,
                    generation: admission.0,
                });
                if admission.1
                    && let Some(observation) = observer
                {
                    observation.breaker_transition(&target.name, crate::breaker::Stage::HalfOpen);
                }
                let attempt_deadline = context.deadline.min(now + self.timeouts.attempt);
                // Each iteration owns every upstream resource until it either
                // fails and tears down or transfers ownership to the HTTP body.
                let mut attempt = Attempt {
                    id,
                    breaker: target.breaker.clone(),
                    admission: Some(admission),
                    _permit: permit,
                    history,
                    base: context.started,
                    observer: observer.cloned(),
                    target: observer.map_or_else(String::new, |_| target.name.clone()),
                    started: None,
                    provider_ok: false,
                    finished: false,
                };
                let payload = target
                    .kind
                    .encode(request, &route.model, max_tokens, target.destination.mode)
                    .map_err(|error| error.kind)?;
                let rate = self
                    .ledger
                    .config
                    .card(&target.name, &route.model)
                    .ok_or(F::Ledger)?;
                let (input_estimate, exposure) =
                    rate.estimate(payload.len(), max_tokens).ok_or(F::Ledger)?;
                let reservation = Reservation {
                    request_id: &context.request_id,
                    ordinal: id.ordinal,
                    key: key_id,
                    target: &target.name,
                    provider: target.kind.code(),
                    model: &route.model,
                    rates: &rate,
                    input_estimate,
                    output_allowance: max_tokens,
                    exposure,
                };
                let reservation_result = self
                    .ledger
                    .bounded(
                        attempt_deadline,
                        self.ledger.reserve(reservation, ledger::unix_time()),
                    )
                    .await
                    .map_err(|error| match error {
                        ledger::Error::BudgetExceeded => F::Budget,
                        _ => F::Ledger,
                    });
                let durable_id = match reservation_result {
                    Ok(id) => id,
                    Err(error) => {
                        if let Some(observation) = observer {
                            observation.denial(error);
                        }
                        attempt.record(Outcome::Failed(error.into()));
                        return Err(error);
                    }
                };
                event(&|| Event::Stage {
                    ordinal: id.ordinal,
                    phase: Phase::Reserved,
                });
                #[cfg(test)]
                ledger::tests::crash_barrier("reserved");
                if *shutdown.borrow() || Instant::now() >= attempt_deadline {
                    let _ = self
                        .ledger
                        .bounded(
                            context.deadline,
                            self.ledger.release_unused(&durable_id, ledger::unix_time()),
                        )
                        .await;
                    return Err(if *shutdown.borrow() {
                        F::Cancelled
                    } else {
                        F::Timeout
                    });
                }
                self.ledger
                    .bounded(
                        attempt_deadline,
                        self.ledger.dispatch(&durable_id, ledger::unix_time()),
                    )
                    .await
                    .map_err(|_| F::Ledger)?;
                event(&|| Event::Stage {
                    ordinal: id.ordinal,
                    phase: Phase::DispatchMarked,
                });
                #[cfg(test)]
                ledger::tests::crash_barrier("marked");
                let account = Account {
                    ledger: self.ledger.clone(),
                    id: durable_id,
                    ordinal: id.ordinal,
                    observer: observer.cloned(),
                };
                let result = if *shutdown.borrow() {
                    Err(F::Cancelled.into())
                } else {
                    self.prepare(
                        target,
                        WireRequest {
                            payload,
                            streaming: request.stream,
                            fallback: route_index > 0,
                        },
                        &identity,
                        attempt_deadline,
                        &account,
                        &mut attempt,
                    )
                    .await
                };
                match result {
                    Ok(prepared) => return Ok(prepared.respond(attempt, account)),
                    Err(error) => {
                        let finalization = if error.kind == F::Ledger || attempt.admission.is_none()
                        {
                            Ok(())
                        } else {
                            account
                                .finalize(UsageEvidence::Unknown, false, context.deadline)
                                .await
                        };
                        history = attempt.finish(Outcome::Failed(error));
                        if Instant::now() >= context.deadline {
                            return Err(F::Timeout);
                        }
                        if finalization.is_err() {
                            return Err(F::Ledger);
                        }
                        if error.kind.stops_routing() {
                            return Err(error.kind);
                        }
                    }
                }
            }
        }
        if Instant::now() >= context.deadline {
            return Err(F::Timeout);
        }
        Err(last_failure(&history, skipped))
    }

    async fn prepare(
        &self,
        target: &Target,
        wire: WireRequest,
        identity: &Identity,
        deadline: Instant,
        account: &Account,
        attempt: &mut Attempt,
    ) -> Result<Prepared, Failure> {
        let response = target
            .kind
            .dispatch(
                &self.transport,
                &target.destination,
                wire.payload,
                wire.streaming,
                deadline,
                || attempt.dispatch(wire.fallback, target.kind.code()),
            )
            .await?;
        if wire.streaming {
            let mut reader = StreamReader::new(target.kind, response, self.limits.frame_bytes);
            let first_deadline = deadline.min(Instant::now() + self.timeouts.first_event);
            let first = account.next(&mut reader, first_deadline).await?;
            attempt.first_event();
            if let StreamEvent::Complete(_, usage) = &first {
                attempt.provider_succeeded();
                account.finalize(*usage, true, first_deadline).await?;
            }
            if Instant::now() >= deadline {
                return Err(F::Timeout.into());
            }
            downstream::prepare_stream(reader, first, identity, self.limits.response_bytes)
        } else {
            let bytes = response.collect().await?;
            let evidence = target.kind.extract_usage(&bytes);
            account.observe(evidence, deadline).await?;
            let completion = target.kind.complete(&bytes)?;
            attempt.first_event();
            attempt.provider_succeeded();
            account.finalize(evidence, true, deadline).await?;
            let prepared =
                downstream::prepare_completion(completion, identity, self.limits.response_bytes)?;
            if Instant::now() >= deadline {
                return Err(F::Timeout.into());
            }
            Ok(prepared)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn ordered_decisions_respect_hint_deadline_and_attempt_identity() {
        let start = Instant::now();
        let policy = RoutingPolicy {
            max_attempts: 3,
            initial_delay: Duration::from_millis(50),
            max_delay: Duration::from_secs(2),
        };
        let mut history = Vec::new();
        let eval = |target, availability, history: &[Record], deadline| {
            decide(DecisionInput {
                policy,
                target,
                target_cap: 2,
                availability,
                history,
                now: start.elapsed(),
                deadline,
            })
        };
        let deadline = Duration::from_secs(4);
        assert_eq!(
            eval(TargetId(0), Availability::Open, &history, deadline),
            Decision::Skip(Availability::Open)
        );
        let Decision::Dispatch(id) = eval(TargetId(0), Availability::Ready, &history, deadline)
        else {
            panic!("expected dispatch")
        };
        history.push(Record {
            id,
            outcome: Outcome::Failed(Failure {
                kind: F::Throttled,
                retry_after: Some(Duration::from_secs(1)),
            }),
            ended: Duration::ZERO,
        });
        assert_eq!(
            eval(TargetId(0), Availability::Ready, &history, deadline),
            Decision::WaitUntil(Duration::from_secs(1))
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        let Decision::Dispatch(id) = eval(TargetId(0), Availability::Ready, &history, deadline)
        else {
            panic!("expected retry")
        };
        assert_eq!(id.ordinal, 2);
        history.push(Record {
            id,
            outcome: Outcome::Failed(F::Server.into()),
            ended: start.elapsed(),
        });
        assert_eq!(
            eval(TargetId(0), Availability::Ready, &history, deadline),
            Decision::Advance
        );
        let Decision::Dispatch(id) = eval(TargetId(1), Availability::Ready, &history, deadline)
        else {
            panic!("expected fallback")
        };
        assert_eq!(
            id,
            AttemptId {
                target: TargetId(1),
                ordinal: 3
            }
        );
        history.push(Record {
            id,
            outcome: Outcome::Failed(F::Malformed.into()),
            ended: start.elapsed(),
        });
        assert_eq!(
            eval(TargetId(2), Availability::Ready, &history, deadline),
            Decision::Stop(F::Malformed)
        );
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(
            eval(TargetId(2), Availability::Ready, &history, deadline),
            Decision::Stop(F::Timeout)
        );
    }

    #[test]
    fn bounded_backoff_ignores_unusable_hints_and_never_retries_nontransient_failures() {
        let now = Duration::ZERO;
        let policy = RoutingPolicy {
            max_attempts: 8,
            initial_delay: Duration::from_millis(600),
            max_delay: Duration::from_secs(1),
        };
        for (kind, hint, expected) in [
            (
                F::Server,
                Some(Duration::MAX),
                Decision::WaitUntil(now + Duration::from_secs(1)),
            ),
            (F::Timeout, None, Decision::Advance),
            (F::Authentication, None, Decision::Advance),
            (F::Capability, None, Decision::Advance),
            (F::Malformed, None, Decision::Advance),
            (F::Unsupported, None, Decision::Advance),
            (F::Cancelled, None, Decision::Stop(F::Cancelled)),
            (F::Internal, None, Decision::Stop(F::Internal)),
        ] {
            let history = (1..=3)
                .map(|ordinal| Record {
                    id: AttemptId {
                        target: TargetId(0),
                        ordinal,
                    },
                    outcome: Outcome::Failed(Failure {
                        kind,
                        retry_after: hint,
                    }),
                    ended: now,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                decide(DecisionInput {
                    policy,
                    target: TargetId(0),
                    target_cap: 8,
                    availability: Availability::Ready,
                    history: &history,
                    now,
                    deadline: now + Duration::from_secs(2)
                }),
                expected
            );
        }
    }
}
