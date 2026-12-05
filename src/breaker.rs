use std::{collections::VecDeque, sync::Mutex};
use tokio::time::Instant;

use crate::{
    config::BreakerConfig,
    failure::{Failure, FailureKind as F},
};

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
#[serde(
    rename_all = "snake_case",
    tag = "kind",
    content = "failure",
    deny_unknown_fields
)]
pub(crate) enum Outcome {
    Succeeded,
    Failed(Failure),
}

#[derive(Clone, Copy)]
pub(crate) struct Admission(pub(crate) u64, pub(crate) bool);

#[derive(Clone, Copy)]
enum Phase {
    Closed,
    Open { since: Instant },
    HalfOpen,
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Stage {
    Closed,
    Open,
    HalfOpen,
}

impl Stage {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Open => "open",
            Self::HalfOpen => "half_open",
        }
    }
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot {
    pub(crate) stage: Stage,
    pub(crate) generation: u64,
}

struct State {
    phase: Phase,
    generation: u64,
    window: VecDeque<bool>,
    failures: usize,
}

pub(crate) struct Breaker {
    config: BreakerConfig,
    state: Mutex<State>,
}

impl Breaker {
    pub(crate) fn new(config: BreakerConfig) -> Self {
        Self {
            config,
            state: Mutex::new(State {
                phase: Phase::Closed,
                generation: 0,
                window: VecDeque::with_capacity(config.window),
                failures: 0,
            }),
        }
    }

    fn eligible(&self, phase: Phase, now: Instant) -> bool {
        match phase {
            Phase::Closed => true,
            Phase::Open { since } => now.saturating_duration_since(since) >= self.config.cooldown,
            Phase::HalfOpen => false,
        }
    }

    pub(crate) fn observe(&self, now: Instant) -> Result<(bool, Snapshot), F> {
        let state = self.state.lock().map_err(|_| F::Internal)?;
        let stage = match state.phase {
            Phase::Closed => Stage::Closed,
            Phase::Open { .. } => Stage::Open,
            Phase::HalfOpen => Stage::HalfOpen,
        };
        Ok((
            self.eligible(state.phase, now),
            Snapshot {
                stage,
                generation: state.generation,
            },
        ))
    }

    #[cfg(test)]
    fn available(&self, now: Instant) -> Result<bool, F> {
        self.observe(now).map(|(available, _)| available)
    }

    pub(crate) fn admit(&self, now: Instant) -> Result<Admission, F> {
        let mut state = self.state.lock().map_err(|_| F::Internal)?;
        if !self.eligible(state.phase, now) {
            return Err(F::Open);
        }
        let probe = matches!(state.phase, Phase::Open { .. });
        if probe {
            state.phase = Phase::HalfOpen;
        }
        Ok(Admission(state.generation, probe))
    }

    pub(crate) fn apply(
        &self,
        admission: Admission,
        outcome: Outcome,
        now: Instant,
    ) -> Option<Stage> {
        let Ok(mut state) = self.state.lock() else {
            return None;
        };
        if state.generation != admission.0 {
            return None;
        }
        let (phase, clear) = match (state.phase, outcome) {
            (Phase::HalfOpen, Outcome::Succeeded) => (Phase::Closed, true),
            (Phase::HalfOpen, Outcome::Failed(_)) => (Phase::Open { since: now }, false),
            (Phase::Closed, outcome) => {
                let failed = match outcome {
                    Outcome::Succeeded => false,
                    Outcome::Failed(error) if error.kind.breaker_failure() => true,
                    Outcome::Failed(_) => return None,
                };
                if state.window.len() == self.config.window
                    && state.window.pop_front() == Some(true)
                {
                    state.failures -= 1;
                }
                state.window.push_back(failed);
                state.failures += usize::from(failed);
                if state.failures < self.config.threshold {
                    return None;
                }
                (Phase::Open { since: now }, false)
            }
            (Phase::Open { .. }, _) => return None,
        };
        state.phase = phase;
        // Wrapping requires 2^64 actual transitions on this individual target.
        state.generation = state.generation.wrapping_add(1);
        if clear {
            state.window.clear();
            state.failures = 0;
        }
        Some(match phase {
            Phase::Closed => Stage::Closed,
            Phase::Open { .. } => Stage::Open,
            Phase::HalfOpen => Stage::HalfOpen,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{Arc, Barrier},
        time::Duration,
    };

    fn make(window: usize, threshold: usize) -> Breaker {
        Breaker::new(BreakerConfig {
            window,
            threshold,
            cooldown: Duration::from_secs(1),
        })
    }

    #[test]
    fn rolling_window_excludes_inconclusive_outcomes_and_evicts_old_failures() {
        let now = Instant::now();
        let breaker = make(2, 2);
        for outcome in [
            Outcome::Failed(F::Server.into()),
            Outcome::Succeeded,
            Outcome::Failed(F::Cancelled.into()),
            Outcome::Failed(F::Authentication.into()),
            Outcome::Failed(F::Malformed.into()),
        ] {
            breaker.apply(breaker.admit(now).unwrap(), outcome, now);
        }
        assert!(breaker.available(now).unwrap());
        breaker.apply(
            breaker.admit(now).unwrap(),
            Outcome::Failed(F::Timeout.into()),
            now,
        );
        assert!(!breaker.available(now).unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn probes_clear_history_or_restart_cooldown_and_ignore_stale_generations() {
        let breaker = make(1, 1);
        let now = Instant::now();
        let stale = breaker.admit(now).unwrap();
        breaker.apply(
            breaker.admit(now).unwrap(),
            Outcome::Failed(F::Server.into()),
            now,
        );
        breaker.apply(stale, Outcome::Succeeded, now);
        assert!(!breaker.available(now).unwrap());
        tokio::time::advance(Duration::from_secs(1)).await;
        let now = Instant::now();
        let probe = breaker.admit(now).unwrap();
        assert!(breaker.admit(now).is_err());
        breaker.apply(probe, Outcome::Failed(F::Cancelled.into()), now);
        assert!(!breaker.available(now).unwrap());
        tokio::time::advance(Duration::from_secs(1)).await;
        let now = Instant::now();
        breaker.apply(breaker.admit(now).unwrap(), Outcome::Succeeded, now);
        breaker.apply(stale, Outcome::Failed(F::Server.into()), now);
        assert!(breaker.admit(now).is_ok());
        assert!(breaker.admit(now).is_ok());
    }

    #[test]
    fn concurrent_half_open_callers_admit_exactly_one_probe() {
        let breaker = Arc::new(make(1, 1));
        let now = Instant::now();
        breaker.apply(
            breaker.admit(now).unwrap(),
            Outcome::Failed(F::Server.into()),
            now,
        );
        let barrier = Arc::new(Barrier::new(8));
        let winners = std::thread::scope(|scope| {
            let mut threads = Vec::new();
            for _ in 0..8 {
                let breaker = breaker.clone();
                let barrier = barrier.clone();
                threads.push(scope.spawn(move || {
                    barrier.wait();
                    usize::from(breaker.admit(now + Duration::from_secs(1)).is_ok())
                }));
            }
            threads
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .sum::<usize>()
        });
        assert_eq!(winners, 1);
    }
}
