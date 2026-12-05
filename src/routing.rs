use std::sync::Arc;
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
    provider::{ProviderKind, StreamReader},
    transport::{Destination, Transport, TransportError},
};

struct Target {
    kind: ProviderKind,
    destination: Destination,
    attempts: u8,
    capacity: Arc<Semaphore>,
    breaker: Arc<Breaker>,
}

impl Target {
    fn new(config: &TargetConfig) -> Result<Self, TransportError> {
        Ok(Self {
            kind: config.kind,
            destination: Destination::new(config)?,
            attempts: config.attempts,
            capacity: Arc::new(Semaphore::new(config.concurrency)),
            breaker: Arc::new(Breaker::new(config.breaker)),
        })
    }
}

pub(crate) struct Routing {
    targets: Vec<Target>,
    transport: Transport,
    policy: RoutingPolicy,
    pub(crate) limits: Limits,
    pub(crate) timeouts: Timeouts,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct AttemptId {
    target: TargetId,
    ordinal: usize,
}

struct Record {
    id: AttemptId,
    outcome: Outcome,
    ended: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Availability {
    Ready,
    Open,
    Saturated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Decision {
    Dispatch(AttemptId),
    WaitUntil(Instant),
    Skip(Availability),
    Advance,
    Stop(F),
}

struct DecisionInput<'a> {
    policy: RoutingPolicy,
    target: TargetId,
    target_cap: u8,
    availability: Availability,
    history: &'a [Record],
    now: Instant,
    deadline: Instant,
}

fn decide(input: DecisionInput<'_>) -> Decision {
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
        if matches!(error.kind, F::Cancelled | F::Internal) {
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
}

impl Attempt {
    fn record(&mut self, outcome: Outcome) {
        if let Some(admission) = self.admission.take() {
            let ended = Instant::now();
            self.breaker.apply(admission, outcome, ended);
            self.history.push(Record {
                id: self.id,
                outcome,
                ended,
            });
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
    pub(crate) fn new(config: &GatewayConfig) -> Result<Self, TransportError> {
        let targets = config
            .targets
            .iter()
            .map(Target::new)
            .collect::<Result<_, _>>()?;
        Ok(Self {
            targets,
            transport: Transport::new(config.limits, config.timeouts)?,
            policy: config.routing,
            limits: config.limits,
            timeouts: config.timeouts,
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
        context: &downstream::RequestContext,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<axum::response::Response, F> {
        let mut history = Vec::with_capacity(usize::from(self.policy.max_attempts));
        let mut skipped = F::Saturated;
        let identity = Identity::new(context, &request.model);
        for route in &alias.routes {
            let target = self.targets.get(route.target.0).ok_or(F::Internal)?;
            loop {
                if *shutdown.borrow() {
                    return Err(F::Cancelled);
                }
                let now = Instant::now();
                let availability = if !target.breaker.available(now)? {
                    Availability::Open
                } else if target.capacity.available_permits() == 0 {
                    Availability::Saturated
                } else {
                    Availability::Ready
                };
                let id = match decide(DecisionInput {
                    policy: self.policy,
                    target: route.target,
                    target_cap: target.attempts,
                    availability,
                    history: &history,
                    now,
                    deadline: context.deadline,
                }) {
                    Decision::Dispatch(id) => id,
                    Decision::WaitUntil(until) => {
                        tokio::select! {
                            biased;
                            _ = shutdown.changed() => return Err(F::Cancelled),
                            _ = sleep_until(until) => {}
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
                    skipped = F::Saturated;
                    break;
                };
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
                        skipped = F::Open;
                        break;
                    }
                    Err(other) => return Err(other),
                };
                let attempt_deadline = context.deadline.min(now + self.timeouts.attempt);
                // Each iteration owns every upstream resource until it either
                // fails and tears down or transfers ownership to the HTTP body.
                let attempt = Attempt {
                    id,
                    breaker: target.breaker.clone(),
                    admission: Some(admission),
                    _permit: permit,
                    history,
                };
                let result = self
                    .prepare(
                        target,
                        request,
                        &route.model,
                        max_tokens,
                        &identity,
                        attempt_deadline,
                    )
                    .await;
                match result {
                    Ok(prepared) => return Ok(prepared.respond(attempt)),
                    Err(error) => {
                        history = attempt.finish(Outcome::Failed(error));
                        if error.kind == F::Internal || error.kind == F::Cancelled {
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
        request: &ChatRequest,
        model: &str,
        cap: u32,
        identity: &Identity,
        deadline: Instant,
    ) -> Result<Prepared, Failure> {
        let response = target
            .kind
            .dispatch(
                &self.transport,
                &target.destination,
                request,
                model,
                cap,
                deadline,
            )
            .await?;
        if request.stream {
            let mut reader = StreamReader::new(target.kind, response, self.limits.frame_bytes);
            let first = reader
                .next(deadline.min(Instant::now() + self.timeouts.first_event))
                .await?;
            downstream::prepare_stream(reader, first, identity, self.limits.response_bytes)
        } else {
            let normalized = target.kind.complete(&response.collect().await?)?;
            let prepared =
                downstream::prepare_completion(normalized, identity, self.limits.response_bytes)?;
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
                now: Instant::now(),
                deadline,
            })
        };
        let deadline = start + Duration::from_secs(4);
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
            ended: start,
        });
        assert_eq!(
            eval(TargetId(0), Availability::Ready, &history, deadline),
            Decision::WaitUntil(start + Duration::from_secs(1))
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
            ended: Instant::now(),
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
            ended: Instant::now(),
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
        let now = Instant::now();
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
