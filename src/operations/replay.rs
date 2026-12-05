use std::{fs::File, io::Read, path::Path, time::Duration};

use serde::{Deserialize, Serialize};

use crate::{
    breaker::Outcome,
    config::{RoutingPolicy, TargetId, identifier},
    failure::FailureKind,
    routing::{self, AttemptId, Availability, Decision, DecisionInput, Record},
};

pub(crate) const MAX_BYTES: usize = 65_536;
pub(crate) const MAX_EVENTS: usize = 192;
const MAX_CLOCK: u64 = 900_000_000_000;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Candidate {
    pub(crate) target: String,
    pub(crate) cap: u8,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Policy {
    max_attempts: u8,
    initial_ms: u64,
    max_ms: u64,
}

impl From<RoutingPolicy> for Policy {
    fn from(policy: RoutingPolicy) -> Self {
        Self {
            max_attempts: policy.max_attempts,
            initial_ms: policy.initial_delay.as_millis() as u64,
            max_ms: policy.max_delay.as_millis() as u64,
        }
    }
}

impl Policy {
    fn runtime(self) -> RoutingPolicy {
        RoutingPolicy {
            max_attempts: self.max_attempts,
            initial_delay: Duration::from_millis(self.initial_ms),
            max_delay: Duration::from_millis(self.max_ms),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Phase {
    CapacityAcquired,
    CapacityUnavailable,
    BreakerRejected,
    Reserved,
    DispatchMarked,
    Sending,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Delivery {
    Finished,
    Failed,
    Deadline,
    Shutdown,
    Interrupted,
}

impl Delivery {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Finished => "finished",
            Self::Failed => "failed",
            Self::Deadline => "deadline",
            Self::Shutdown => "shutdown",
            Self::Interrupted => "interrupted",
        }
    }
}

pub(crate) use crate::ledger::{Evidence, Financial};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case", tag = "event", deny_unknown_fields)]
pub(crate) enum Event {
    Decision {
        at_ns: u64,
        target: String,
        available: Availability,
        breaker: crate::breaker::Snapshot,
        result: Choice,
    },
    Stage {
        ordinal: usize,
        phase: Phase,
    },
    BreakerAdmission {
        ordinal: usize,
        generation: u64,
    },
    AttemptEnd {
        at_ns: u64,
        ordinal: usize,
        outcome: Outcome,
    },
    ProviderCompleted {
        ordinal: usize,
    },
    Accounting {
        ordinal: usize,
        state: Financial,
        evidence: Evidence,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(
    rename_all = "snake_case",
    tag = "kind",
    content = "value",
    deny_unknown_fields
)]
pub(crate) enum Choice {
    Dispatch(usize),
    WaitUntil(u64),
    Skip(Availability),
    Advance,
    Stop(FailureKind),
}

impl Choice {
    pub(crate) fn of(decision: Decision) -> Self {
        match decision {
            Decision::Dispatch(id) => Self::Dispatch(id.ordinal),
            Decision::WaitUntil(until) => Self::WaitUntil(nanos(until)),
            Decision::Skip(reason) => Self::Skip(reason),
            Decision::Advance => Self::Advance,
            Decision::Stop(kind) => Self::Stop(kind),
        }
    }

    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Dispatch(_) => "dispatch",
            Self::WaitUntil(_) => "wait",
            Self::Skip(_) => "skip",
            Self::Advance => "advance",
            Self::Stop(_) => "stop",
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Trace {
    schema: u8,
    algorithm: u8,
    pub(crate) request_id: String,
    pub(crate) alias: String,
    pub(crate) captured_at: i64,
    pub(crate) candidates: Vec<Candidate>,
    policy: Policy,
    deadline_ns: u64,
    pub(crate) events: Vec<Event>,
    pub(crate) committed: bool,
    pub(crate) http_status: Option<u16>,
    pub(crate) delivery: Option<Delivery>,
    pub(crate) complete: bool,
}

impl Trace {
    pub(crate) fn new(
        request_id: String,
        alias: String,
        candidates: Vec<Candidate>,
        policy: RoutingPolicy,
        deadline: Duration,
    ) -> Self {
        Self {
            schema: 1,
            algorithm: 1,
            request_id,
            alias,
            candidates,
            policy: policy.into(),
            captured_at: crate::ledger::unix_time(),
            deadline_ns: nanos(deadline),
            events: Vec::new(),
            committed: false,
            http_status: None,
            delivery: None,
            complete: true,
        }
    }

    pub(crate) fn push(&mut self, event: Event) {
        if self.events.len() == MAX_EVENTS {
            self.complete = false;
            return;
        }
        self.events.push(event);
    }

    pub(crate) fn verify(&self) -> Result<usize, VerifyError> {
        let p = self.policy;
        if self.schema != 1
            || self.algorithm != 1
            || !self.complete
            || self.delivery.is_none()
            || !request_id(&self.request_id)
            || !identifier(&self.alias, 64)
            || !(0..=i64::MAX).contains(&self.captured_at)
            || !self.http_status.is_none_or(|s| (100..=599).contains(&s))
            || self.committed != self.http_status.is_some()
            || self.candidates.is_empty()
            || self.candidates.len() > 16
            || self.events.len() > MAX_EVENTS
            || self.events.is_empty()
            || !(1..=MAX_CLOCK).contains(&self.deadline_ns)
            || !(1..=16).contains(&p.max_attempts)
            || !(1..=30_000).contains(&p.max_ms)
            || !(1..=p.max_ms).contains(&p.initial_ms)
            || self.candidates.iter().enumerate().any(|(i, c)| {
                !identifier(&c.target, 64)
                    || !(1..=p.max_attempts.min(8)).contains(&c.cap)
                    || self.candidates[..i]
                        .iter()
                        .any(|prev| prev.target == c.target)
            })
        {
            return Err(VerifyError::Invalid);
        }

        let mut history = Vec::with_capacity(16);
        let mut target_index = 0;
        let mut previous_ns = 0;
        let mut decisions = 0;
        let mut pending = None::<(AttemptId, u8)>;
        let mut stopped = false;
        let mut ended = [false; 16];
        let mut provider_completed = [false; 16];
        let mut financial = [None; 16];
        let mut sent = [false; 16];
        let mut wait = 0;
        for (index, event) in self.events.iter().enumerate() {
            match event {
                Event::Decision {
                    at_ns,
                    target,
                    available,
                    result,
                    breaker,
                } => {
                    use crate::breaker::Stage;
                    if matches!(
                        (breaker.stage, available),
                        (Stage::Closed, Availability::Open)
                            | (
                                Stage::HalfOpen,
                                Availability::Ready | Availability::Saturated
                            )
                    ) || stopped
                        || pending.is_some()
                        || *at_ns < previous_ns
                        || *at_ns < wait
                        || *at_ns > MAX_CLOCK
                        || self
                            .candidates
                            .get(target_index)
                            .is_none_or(|c| &c.target != target)
                    {
                        return Err(VerifyError::Invalid);
                    }
                    let computed = routing::decide(DecisionInput {
                        policy: p.runtime(),
                        target: TargetId(target_index),
                        target_cap: self.candidates[target_index].cap,
                        availability: *available,
                        history: &history,
                        now: Duration::from_nanos(*at_ns),
                        deadline: Duration::from_nanos(self.deadline_ns),
                    });
                    if Choice::of(computed) != *result {
                        return Err(VerifyError::Diverged(index + 1));
                    }
                    decisions += 1;
                    previous_ns = *at_ns;
                    wait = 0;
                    match computed {
                        Decision::Dispatch(id) => pending = Some((id, 0)),
                        Decision::Skip(_) | Decision::Advance => target_index += 1,
                        Decision::WaitUntil(until) => wait = nanos(until),
                        Decision::Stop(_) => stopped = true,
                    }
                }
                Event::Stage { ordinal, phase } => {
                    let (id, stage) = pending
                        .as_mut()
                        .filter(|(id, _)| id.ordinal == *ordinal)
                        .ok_or(VerifyError::Invalid)?;
                    match (*stage, phase) {
                        (0, Phase::CapacityAcquired) => *stage = 1,
                        (0, Phase::CapacityUnavailable) | (1, Phase::BreakerRejected) => {
                            pending = None;
                            target_index += 1;
                        }
                        (2, Phase::Reserved) => *stage = 3,
                        (3, Phase::DispatchMarked) => *stage = 4,
                        (4, Phase::Sending) => {
                            *stage = 5;
                            sent[id.ordinal - 1] = true;
                        }
                        _ => return Err(VerifyError::Invalid),
                    }
                }
                Event::BreakerAdmission { ordinal, .. } => {
                    let (_, stage) = pending
                        .as_mut()
                        .filter(|(id, stage)| id.ordinal == *ordinal && *stage == 1)
                        .ok_or(VerifyError::Invalid)?;
                    *stage = 2;
                }
                Event::AttemptEnd {
                    at_ns,
                    ordinal,
                    outcome,
                } => {
                    let (id, stage) = pending
                        .take()
                        .filter(|(id, _)| id.ordinal == *ordinal)
                        .ok_or(VerifyError::Invalid)?;
                    if *at_ns < previous_ns
                        || *at_ns > MAX_CLOCK
                        || stage < 2
                        || matches!(outcome, Outcome::Succeeded)
                            && (stage != 5 || !provider_completed[id.ordinal - 1])
                    {
                        return Err(VerifyError::Invalid);
                    }
                    previous_ns = *at_ns;
                    if let Outcome::Failed(failure) = outcome
                        && failure.retry_after.is_some_and(|d| d.subsec_nanos() != 0)
                    {
                        return Err(VerifyError::Invalid);
                    }
                    history.push(Record {
                        id,
                        outcome: *outcome,
                        ended: Duration::from_nanos(*at_ns),
                    });
                    ended[id.ordinal - 1] = true;
                    stopped = matches!(outcome, Outcome::Succeeded);
                }
                Event::ProviderCompleted { ordinal } => {
                    let i = ordinal
                        .checked_sub(1)
                        .filter(|i| *i < 16)
                        .ok_or(VerifyError::Invalid)?;
                    if !sent[i] || provider_completed[i] || ended[i] {
                        return Err(VerifyError::Invalid);
                    }
                    provider_completed[i] = true;
                }
                Event::Accounting {
                    ordinal,
                    state,
                    evidence,
                } => {
                    let i = ordinal
                        .checked_sub(1)
                        .filter(|i| *i < 16)
                        .ok_or(VerifyError::Invalid)?;
                    if financial[i].is_some()
                        || (*state == Financial::Settled && *evidence != Evidence::Reported)
                        || !sent[i]
                            && !pending
                                .is_some_and(|(id, stage)| id.ordinal == *ordinal && stage >= 2)
                    {
                        return Err(VerifyError::Invalid);
                    }
                    financial[i] = Some(*state);
                }
            }
        }
        let interrupted = matches!(
            self.delivery,
            Some(Delivery::Deadline | Delivery::Interrupted | Delivery::Shutdown)
        );
        if matches!(self.delivery, Some(Delivery::Finished))
            && self
                .http_status
                .is_some_and(|status| (200..300).contains(&status))
            && !history.last().is_some_and(|record| {
                matches!(record.outcome, Outcome::Succeeded)
                    && matches!(
                        financial[record.id.ordinal - 1],
                        Some(Financial::Settled | Financial::Uncertain)
                    )
            })
        {
            return Err(VerifyError::Invalid);
        }
        if pending.is_some_and(|(_, stage)| stage >= 2 || !interrupted)
            || decisions == 0
            || wait != 0 && !interrupted
            || matches!(self.delivery, Some(Delivery::Finished)) && !self.committed
        {
            return Err(VerifyError::Invalid);
        }
        Ok(decisions)
    }
}

pub(crate) fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) fn request_id(value: &str) -> bool {
    let b = value.as_bytes();
    b.len() == 52
        && b.starts_with(b"wb-")
        && b[35] == b'-'
        && b[3..35]
            .iter()
            .chain(&b[36..])
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(c))
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum VerifyError {
    #[error("Invalid, incompatible, or incomplete routing record.")]
    Invalid,
    #[error("Routing decision diverges at event {0}.")]
    Diverged(usize),
}

pub(crate) fn file(path: &Path) -> Result<usize, VerifyError> {
    if !std::fs::metadata(path)
        .map_err(|_| VerifyError::Invalid)?
        .is_file()
    {
        return Err(VerifyError::Invalid);
    }
    let file = File::open(path).map_err(|_| VerifyError::Invalid)?;
    let mut bytes = Vec::new();
    file.take(MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| VerifyError::Invalid)?;
    if bytes.len() > MAX_BYTES {
        return Err(VerifyError::Invalid);
    }
    serde_json::from_slice::<Trace>(&bytes)
        .map_err(|_| VerifyError::Invalid)?
        .verify()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::{Failure, FailureKind as F};

    fn configured_trace() -> Trace {
        Trace::new(
            format!("wb-{}-{}", "a".repeat(32), "0".repeat(16)),
            "text".into(),
            ["primary", "secondary", "tertiary"]
                .into_iter()
                .map(|target| Candidate {
                    target: target.into(),
                    cap: 2,
                })
                .collect(),
            RoutingPolicy {
                max_attempts: 4,
                initial_delay: Duration::from_millis(100),
                max_delay: Duration::from_secs(1),
            },
            Duration::from_secs(2),
        )
    }

    fn decision(
        trace: &mut Trace,
        time_ms: u64,
        target: &str,
        available: Availability,
        result: Choice,
    ) {
        trace.push(Event::Decision {
            at_ns: time_ms * 1_000_000,
            target: target.into(),
            available,
            breaker: crate::breaker::Snapshot {
                stage: if available == Availability::Open {
                    crate::breaker::Stage::Open
                } else {
                    crate::breaker::Stage::Closed
                },
                generation: 0,
            },
            result,
        });
    }

    fn attempt(trace: &mut Trace, ordinal: usize, stop_ms: u64, outcome: Outcome) {
        trace.push(Event::Stage {
            ordinal,
            phase: Phase::CapacityAcquired,
        });
        trace.push(Event::BreakerAdmission {
            ordinal,
            generation: 0,
        });
        for phase in [Phase::Reserved, Phase::DispatchMarked, Phase::Sending] {
            trace.push(Event::Stage { ordinal, phase });
        }
        if matches!(outcome, Outcome::Succeeded) {
            trace.push(Event::ProviderCompleted { ordinal });
        }
        trace.push(Event::Accounting {
            ordinal,
            state: Financial::Uncertain,
            evidence: Evidence::Unknown,
        });
        trace.push(Event::AttemptEnd {
            at_ns: stop_ms * 1_000_000,
            ordinal,
            outcome,
        });
    }

    #[test]
    fn replay_reconstructs_availability_race_retry_and_deadline() {
        let mut trace = configured_trace();
        decision(
            &mut trace,
            0,
            "primary",
            Availability::Open,
            Choice::Skip(Availability::Open),
        );
        decision(
            &mut trace,
            1,
            "secondary",
            Availability::Ready,
            Choice::Dispatch(1),
        );
        trace.push(Event::Stage {
            ordinal: 1,
            phase: Phase::CapacityUnavailable,
        });
        decision(
            &mut trace,
            2,
            "tertiary",
            Availability::Ready,
            Choice::Dispatch(1),
        );
        attempt(
            &mut trace,
            1,
            5,
            Outcome::Failed(Failure {
                kind: F::Throttled,
                retry_after: Some(Duration::from_secs(1)),
            }),
        );
        decision(
            &mut trace,
            6,
            "tertiary",
            Availability::Ready,
            Choice::WaitUntil(1_005_000_000),
        );
        decision(
            &mut trace,
            1005,
            "tertiary",
            Availability::Ready,
            Choice::Dispatch(2),
        );
        attempt(&mut trace, 2, 1980, Outcome::Failed(F::Server.into()));
        decision(
            &mut trace,
            2000,
            "tertiary",
            Availability::Ready,
            Choice::Stop(F::Timeout),
        );
        trace.delivery = Some(Delivery::Deadline);
        let bytes = serde_json::to_vec(&trace).unwrap();
        for _ in 0..3 {
            let copy = serde_json::from_slice::<Trace>(&bytes).unwrap();
            assert_eq!(copy.verify().unwrap(), 6);
            assert_eq!(serde_json::to_vec(&copy).unwrap(), bytes);
        }
        trace.events.swap(4, 5);
        assert!(matches!(trace.verify(), Err(VerifyError::Invalid)));
    }

    #[test]
    fn replay_rejects_bad_versions_incomplete_records_bad_identities_and_divergence() {
        let mut trace = configured_trace();
        decision(
            &mut trace,
            3,
            "primary",
            Availability::Ready,
            Choice::Dispatch(1),
        );
        attempt(&mut trace, 1, 4, Outcome::Succeeded);
        trace.delivery = Some(Delivery::Finished);
        trace.http_status = Some(200);
        trace.committed = true;
        assert_eq!(trace.verify().unwrap(), 1);
        let bytes = serde_json::to_vec(&trace).unwrap();
        for (field, value) in [
            ("schema", serde_json::json!(2)),
            ("algorithm", serde_json::json!(3)),
            ("complete", serde_json::json!(false)),
            ("deadline_ns", serde_json::json!(u64::MAX)),
            ("request_id", serde_json::json!("invalid")),
        ] {
            let mut invalid: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            invalid[field] = value;
            let invalid: Trace = serde_json::from_value(invalid).unwrap();
            assert!(matches!(invalid.verify(), Err(VerifyError::Invalid)));
        }
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), vec![b' '; MAX_BYTES + 1]).unwrap();
        assert!(matches!(
            super::file(file.path()),
            Err(VerifyError::Invalid)
        ));
        let Event::Decision { result, .. } = &mut trace.events[0] else {
            panic!("missing decision");
        };
        *result = Choice::Advance;
        assert!(matches!(trace.verify(), Err(VerifyError::Diverged(1))));
    }
}
