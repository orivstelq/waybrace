use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    time::Duration,
};

use serde::{Deserialize, Serialize};

use crate::{
    config::{GatewayConfig, identifier},
    destination::Mode,
    provider::{ProviderKind, UsageEvidence},
};

const UNIT: i128 = 1_000_000;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LedgerConfig {
    pub(crate) path: PathBuf,
    pub(crate) instance_limit_micro: i64,
    pub(crate) key_limit_micro: i64,
    #[serde(default)]
    pub(crate) key_limits: BTreeMap<String, i64>,
    #[serde(default)]
    pub(crate) zero_cost_targets: BTreeSet<String>,
    #[serde(default)]
    pricing: BTreeMap<String, BTreeMap<String, RateCard>>,
    #[serde(default = "connections")]
    pub(crate) connections: u32,
    #[serde(default = "busy")]
    pub(crate) busy_ms: u64,
    #[serde(default = "acquire")]
    pub(crate) acquire_ms: u64,
    #[serde(default = "operation")]
    pub(crate) operation_ms: u64,
}

fn connections() -> u32 {
    4
}
fn busy() -> u64 {
    250
}
fn acquire() -> u64 {
    500
}
fn operation() -> u64 {
    1_500
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RateCard {
    pub(crate) revision: String,
    pub(crate) input_per_million: i64,
    pub(crate) output_per_million: i64,
    pub(crate) cache_read_per_million: Option<i64>,
    pub(crate) cache_write_per_million: Option<i64>,
    input_tokens_per_byte: u32,
    input_overhead_tokens: u32,
}

impl LedgerConfig {
    pub(crate) fn validate(&self, gateway: &GatewayConfig) -> bool {
        if self.path.as_os_str().is_empty()
            || self.path.file_name().is_none()
            || !(1..=16).contains(&self.connections)
            || !(1..=5_000).contains(&self.operation_ms)
            || !(1..=self.operation_ms).contains(&self.busy_ms)
            || !(1..=self.operation_ms).contains(&self.acquire_ms)
            || self.instance_limit_micro < 0
            || self.key_limit_micro < 0
            || self.key_limits.len() > 1024
            || self
                .key_limits
                .iter()
                .any(|(key, amount)| !identifier(key, 64) || *amount < 0)
        {
            return false;
        }
        let mut referenced = BTreeSet::new();
        for alias in gateway.models.values() {
            for route in &alias.routes {
                let target = &gateway.targets[route.target.0];
                referenced.insert((target.name.as_str(), route.model.as_str()));
                if self.card(&target.name, &route.model).is_none_or(|card| {
                    !card.valid(target.kind)
                        || target.mode == Mode::PublicHttps
                            && (card.input_per_million <= 0
                                || card.output_per_million <= 0
                                || self.zero_cost_targets.contains(&target.name))
                }) {
                    return false;
                }
            }
        }
        self.pricing.iter().all(|(target, models)| {
            !models.is_empty()
                && !self.zero_cost_targets.contains(target)
                && models
                    .keys()
                    .all(|model| referenced.contains(&(target.as_str(), model.as_str())))
        }) && self
            .zero_cost_targets
            .iter()
            .all(|target| referenced.iter().any(|(name, _)| *name == target))
    }

    pub(crate) fn card(&self, target: &str, model: &str) -> Option<RateCard> {
        if self.zero_cost_targets.contains(target) {
            Some(RateCard {
                revision: "local-zero-v1".to_owned(),
                input_per_million: 0,
                output_per_million: 0,
                cache_read_per_million: None,
                cache_write_per_million: None,
                input_tokens_per_byte: 1,
                input_overhead_tokens: 0,
            })
        } else {
            self.pricing.get(target)?.get(model).cloned()
        }
    }

    pub(crate) fn key_limit(&self, key: &str) -> i64 {
        self.key_limits
            .get(key)
            .copied()
            .unwrap_or(self.key_limit_micro)
    }

    pub(crate) fn operation_timeout(&self) -> Duration {
        Duration::from_millis(self.operation_ms)
    }
}

impl RateCard {
    fn valid(&self, kind: ProviderKind) -> bool {
        identifier(&self.revision,64)
            && self.input_per_million>=0 && self.output_per_million>=0
            && self.cache_read_per_million.is_none_or(|rate| rate>=0)
            && self.cache_write_per_million.is_none_or(|rate| rate>=0)
            && (1..=16).contains(&self.input_tokens_per_byte) && self.input_overhead_tokens<=131_072
            && match kind {
                ProviderKind::OpenAi=>self.cache_write_per_million.is_none(),
                ProviderKind::Anthropic=>self.cache_read_per_million.is_some()==self.cache_write_per_million.is_some(),
                ProviderKind::Ollama=>self.cache_read_per_million.is_none()&&self.cache_write_per_million.is_none(),
            }
            // Validate the maximum possible gateway payload and output cap.
            && self.estimate(2*1024*1024,32_768).is_some()
    }

    pub(crate) fn estimate(&self, bytes: usize, output: u32) -> Option<(i64, i64)> {
        let input = u64::try_from(bytes)
            .ok()?
            .checked_mul(u64::from(self.input_tokens_per_byte))?
            .checked_add(u64::from(self.input_overhead_tokens))?;
        let rate = self
            .input_per_million
            .max(self.cache_read_per_million.unwrap_or(0))
            .max(self.cache_write_per_million.unwrap_or(0));
        Some((
            i64::try_from(input).ok()?,
            amount(&[(input, rate), (output.into(), self.output_per_million)])?,
        ))
    }

    pub(crate) fn charge(&self, evidence: UsageEvidence) -> Option<i64> {
        let breakdown = evidence.accounting(
            self.cache_read_per_million.is_some(),
            self.cache_write_per_million.is_some(),
        )?;
        amount(&[
            (breakdown.input, self.input_per_million),
            (
                breakdown.read,
                self.cache_read_per_million
                    .unwrap_or(self.input_per_million),
            ),
            (
                breakdown.write,
                self.cache_write_per_million
                    .unwrap_or(self.input_per_million),
            ),
            (breakdown.output, self.output_per_million),
        ])
    }
}

fn amount(categories: &[(u64, i64)]) -> Option<i64> {
    let numerator = categories.iter().try_fold(0_i128, |sum, &(count, rate)| {
        if rate < 0 {
            return None;
        }
        sum.checked_add(i128::from(count).checked_mul(i128::from(rate))?)
    })?;
    let rounded = numerator / UNIT + i128::from(numerator % UNIT != 0);
    i64::try_from(rounded).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn checked_rounding_once_and_numeric_boundaries() {
        for (categories, expected) in [
            (vec![(0, 0)], Some(0)),
            (vec![(1, 1), (1, 1)], Some(1)),
            (vec![(1, 1_000_000)], Some(1)),
            (vec![(1, 1_000_001)], Some(2)),
            (vec![(1_000_000, i64::MAX)], Some(i64::MAX)),
            (vec![(1_000_001, i64::MAX)], None),
            (vec![(u64::MAX, i64::MAX); 4], None),
            (vec![(0, -1)], None),
        ] {
            assert_eq!(amount(&categories), expected);
        }
    }

    #[test]
    fn native_cache_categories_price_without_counting_reads_twice() {
        let mut card = RateCard {
            revision: "local-test".into(),
            input_per_million: 1_000_000,
            output_per_million: 2_000_000,
            cache_read_per_million: Some(3_000_000),
            cache_write_per_million: None,
            input_tokens_per_byte: 1,
            input_overhead_tokens: 0,
        };
        let native = |kind: ProviderKind, body: &[u8]| kind.extract_usage(body);
        assert!(card.valid(ProviderKind::OpenAi));
        assert!(!card.valid(ProviderKind::Anthropic));
        assert!(!card.valid(ProviderKind::Ollama));
        for (json, expected) in [
            (br#"{"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8,"prompt_tokens_details":{"cached_tokens":2}}}"#.as_slice(), Some(15)),
            (br#"{"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8,"prompt_tokens_details":{"cached_tokens":6}}}"#.as_slice(), None),
            (br#"{"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}"#.as_slice(), None),
            (br#"{"usage":{"prompt_tokens":5}}"#.as_slice(), None),
        ] {
            assert_eq!(card.charge(native(ProviderKind::OpenAi, json)), expected);
        }
        card.cache_write_per_million = Some(4_000_000);
        assert!(!card.valid(ProviderKind::OpenAi));
        assert!(card.valid(ProviderKind::Anthropic));
        assert_eq!(card.charge(native(ProviderKind::Anthropic,
            br#"{"usage":{"input_tokens":2,"cache_read_input_tokens":3,"cache_creation_input_tokens":4,"output_tokens":7}}"#)), Some(41));
        assert_eq!(
            card.charge(native(
                ProviderKind::Anthropic,
                br#"{"usage":{"input_tokens":2,"cache_read_input_tokens":3,"output_tokens":7}}"#
            )),
            None
        );
    }
}
