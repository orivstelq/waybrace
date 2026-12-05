use std::{net::SocketAddr, time::Duration};

use reqwest::Url;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::config::{GatewayConfig, env_name, loopback_socket};

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Settings {
    pub(crate) logs: LogFormat,
    pub(crate) verbosity: Verbosity,
    pub(crate) operations: Option<Operations>,
    pub(crate) otlp: Option<Otlp>,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LogFormat {
    #[default]
    Off,
    Text,
    Json,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Verbosity {
    Warn,
    #[default]
    Info,
    Debug,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Operations {
    pub(crate) listener: SocketAddr,
    credential_env: String,
    #[serde(default = "enabled")]
    pub(crate) metrics: bool,
    #[serde(default = "connections")]
    pub(crate) connections: usize,
    #[serde(default = "query_ms")]
    pub(crate) query_ms: u64,
    #[serde(default = "recent")]
    pub(crate) recent: usize,
    #[serde(default = "refresh_ms")]
    pub(crate) refresh_ms: u64,
    pub(crate) records: Option<Records>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Records {
    pub(crate) queue: usize,
    pub(crate) max_records: i64,
    pub(crate) max_age_seconds: i64,
    pub(crate) cleanup_batch: i64,
}

impl Default for Records {
    fn default() -> Self {
        Self {
            queue: 64,
            max_records: 2048,
            max_age_seconds: 86400,
            cleanup_batch: 32,
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Otlp {
    pub(crate) endpoint: String,
    #[serde(default = "export_queue")]
    pub(crate) queue: usize,
    #[serde(default = "export_batch")]
    pub(crate) batch: usize,
    #[serde(default = "export_ms")]
    pub(crate) timeout_ms: u64,
    #[serde(default = "sample_every")]
    pub(crate) sample_every: u32,
}

fn enabled() -> bool {
    true
}
fn connections() -> usize {
    8
}
fn query_ms() -> u64 {
    350
}
fn recent() -> usize {
    16
}
fn refresh_ms() -> u64 {
    1000
}
fn export_queue() -> usize {
    128
}
fn export_batch() -> usize {
    16
}
fn export_ms() -> u64 {
    250
}
fn sample_every() -> u32 {
    1
}

impl Settings {
    pub(crate) fn valid(&self, data: SocketAddr, gateway: Option<&GatewayConfig>) -> bool {
        let allowed = |addr: SocketAddr| {
            loopback_socket(&addr.to_string()).is_some()
                && addr != data
                && gateway.is_none_or(|g| {
                    g.targets.iter().all(|t| {
                        t.endpoint
                            .socket_addrs(|| None)
                            .is_ok_and(|targets| !targets.contains(&addr))
                    })
                })
        };
        self.operations.as_ref().is_none_or(|ops| {
            allowed(ops.listener)
                && env_name(&ops.credential_env)
                && (1..=32).contains(&ops.connections)
                && (25..=2000).contains(&ops.query_ms)
                && (1..=50).contains(&ops.recent)
                && (250..=10_000).contains(&ops.refresh_ms)
                && ops.records.is_none_or(|r| {
                    (1..=256).contains(&r.queue)
                        && (1..=10_000).contains(&r.max_records)
                        && (1..=604_800).contains(&r.max_age_seconds)
                        && (1..=128).contains(&r.cleanup_batch)
                })
        }) && self.otlp.as_ref().is_none_or(|export| {
            let Some(addr) = collector(&export.endpoint) else {
                return false;
            };
            allowed(addr)
                && self
                    .operations
                    .as_ref()
                    .is_none_or(|ops| addr != ops.listener)
                && (1..=512).contains(&export.queue)
                && (1..=32).contains(&export.batch)
                && export.batch <= export.queue
                && (10..=1000).contains(&export.timeout_ms)
                && (1..=10_000).contains(&export.sample_every)
        })
    }
}

fn collector(endpoint: &str) -> Option<SocketAddr> {
    let socket = endpoint
        .strip_prefix("http://")?
        .strip_suffix("/v1/traces")?;
    let addr = loopback_socket(socket)?;
    if Url::parse(endpoint).ok()?.port_or_known_default()? != addr.port() {
        return None;
    }
    Some(addr)
}

impl Operations {
    pub(crate) fn timeout(&self) -> Duration {
        Duration::from_millis(self.query_ms)
    }

    pub(crate) fn credential(&self) -> Option<String> {
        let value = std::env::var(&self.credential_env).ok()?;
        credential_digest(&value)?;
        Some(value)
    }
}

pub(crate) fn credential_digest(token: &str) -> Option<[u8; 32]> {
    let hex = token.strip_prefix("wb_ops_")?;
    (hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| Sha256::digest(token.as_bytes()).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_validation_rejects_unsafe_and_conflicting_operational_destinations() {
        let data = "127.0.0.1:8080".parse().unwrap();
        for (ops, collector, expected) in [
            ("127.0.0.1:9098", "http://127.0.0.1:4318/v1/traces", true),
            ("[::1]:9098", "http://[::1]:4318/v1/traces", true),
            ("127.0.0.1:8080", "http://127.0.0.1:4318/v1/traces", false),
            ("0.0.0.0:9098", "http://127.0.0.1:4318/v1/traces", false),
            ("127.0.0.1:9098", "http://localhost:4318/v1/traces", false),
            ("127.0.0.1:9098", "http://127.0.0.1:9098/v1/traces", false),
            ("127.0.0.1:9098", "http://192.0.2.1:4318/v1/traces", false),
            (
                "127.0.0.1:9098",
                "http://127.0.0.1:4318/v1/traces?x=1",
                false,
            ),
        ] {
            let settings = toml::from_str::<Settings>(&format!(
                "[operations]\nlistener='{ops}'\ncredential_env='WB_UNSET_TEST'\n[otlp]\nendpoint='{collector}'"
            )).unwrap();
            assert_eq!(settings.valid(data, None), expected);
        }
    }
}
