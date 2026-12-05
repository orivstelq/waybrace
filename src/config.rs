use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Read};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::Path;
use std::time::Duration;

use serde::Deserialize;
use thiserror::Error;

use crate::{
    destination::Mode, operations::config::Settings as TelemetrySettings, pricing::LedgerConfig,
    provider::ProviderKind,
};

const MAX_CONFIG_BYTES: usize = 64 * 1024;
const SCHEMA_VERSION: i64 = 1;
const DEFAULT_LISTENER: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8080));

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: Option<i64>,
    listener: Option<String>,
    gateway: Option<GatewaySettings>,
    ledger: Option<LedgerConfig>,
    #[serde(default)]
    telemetry: TelemetrySettings,
    #[serde(default)]
    deployment: Deployment,
}

pub(crate) struct ValidatedConfig {
    pub(crate) listener: SocketAddr,
    pub(crate) gateway: Option<GatewayConfig>,
    pub(crate) ledger: Option<LedgerConfig>,
    pub(crate) telemetry: TelemetrySettings,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Deployment {
    trusted_tls_proxy: bool,
    public_providers: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewaySettings {
    mock: Option<MockSettings>,
    targets: Option<BTreeMap<String, TargetSettings>>,
    models: BTreeMap<String, ModelSettings>,
    routing: Option<RoutingPolicy>,
    #[serde(default)]
    keys: BTreeMap<String, KeySettings>,
    #[serde(default)]
    limits: Limits,
    #[serde(default)]
    timeouts: Timeouts,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MockSettings {
    endpoint: String,
    credential_env: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeySettings {
    sha256: String,
    aliases: Vec<String>,
    #[serde(default = "default_key_rate")]
    rate_per_second: u32,
    #[serde(default = "default_key_rate")]
    burst: u32,
    concurrency: Option<usize>,
}

fn default_key_rate() -> u32 {
    1_000
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TargetSettings {
    kind: ProviderKind,
    #[serde(default)]
    mode: Mode,
    endpoint: String,
    credential_env: Option<String>,
    #[serde(default = "one_attempt")]
    attempts: u8,
    concurrency: Option<usize>,
    #[serde(default)]
    breaker: BreakerConfig,
}

fn one_attempt() -> u8 {
    1
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ModelSettings {
    Legacy(String),
    Routed(AliasSettings),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AliasSettings {
    routes: Vec<RouteSettings>,
    max_input_bytes: Option<usize>,
    max_output_tokens: Option<u32>,
    max_messages: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteSettings {
    target: String,
    model: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TargetId(pub(crate) usize);

pub(crate) struct Route {
    pub(crate) target: TargetId,
    pub(crate) model: String,
}

pub(crate) struct AliasConfig {
    pub(crate) routes: Vec<Route>,
    pub(crate) max_input_bytes: usize,
    pub(crate) max_output_tokens: u32,
    pub(crate) max_messages: usize,
}

pub(crate) struct TargetConfig {
    pub(crate) mode: Mode,
    pub(crate) name: String,
    pub(crate) kind: ProviderKind,
    pub(crate) endpoint: reqwest::Url,
    pub(crate) credential_env: Option<String>,
    pub(crate) attempts: u8,
    pub(crate) concurrency: usize,
    pub(crate) breaker: BreakerConfig,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RoutingPolicy {
    pub(crate) max_attempts: u8,
    #[serde(deserialize_with = "milliseconds", rename = "initial_delay_ms")]
    pub(crate) initial_delay: Duration,
    #[serde(deserialize_with = "milliseconds", rename = "max_delay_ms")]
    pub(crate) max_delay: Duration,
}
impl Default for RoutingPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            initial_delay: Duration::from_millis(50),
            max_delay: Duration::from_secs(1),
        }
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct BreakerConfig {
    pub(crate) window: usize,
    pub(crate) threshold: usize,
    #[serde(deserialize_with = "milliseconds", rename = "cooldown_ms")]
    pub(crate) cooldown: Duration,
}

impl Default for BreakerConfig {
    fn default() -> Self {
        Self {
            window: 10,
            threshold: 5,
            cooldown: Duration::from_secs(5),
        }
    }
}

pub(crate) struct GatewayConfig {
    pub(crate) targets: Vec<TargetConfig>,
    pub(crate) models: BTreeMap<String, AliasConfig>,
    pub(crate) routing: RoutingPolicy,
    pub(crate) keys: BTreeMap<String, KeyConfig>,
    pub(crate) limits: Limits,
    pub(crate) timeouts: Timeouts,
}

pub(crate) struct KeyConfig {
    pub(crate) digest: [u8; 32],
    pub(crate) aliases: BTreeSet<String>,
    pub(crate) rate_per_second: u32,
    pub(crate) burst: u32,
    pub(crate) concurrency: usize,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Limits {
    pub(crate) request_bytes: usize,
    pub(crate) response_bytes: usize,
    pub(crate) frame_bytes: usize,
    pub(crate) messages: usize,
    pub(crate) max_output_tokens: u32,
    pub(crate) ingress: usize,
    pub(crate) requests: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            request_bytes: 64 * 1024,
            response_bytes: 512 * 1024,
            frame_bytes: 16 * 1024,
            messages: 64,
            max_output_tokens: 1024,
            ingress: 32,
            requests: 16,
        }
    }
}

impl Limits {
    fn validate(self) -> Result<(), ConfigError> {
        let valid = (1024..=256 * 1024).contains(&self.request_bytes)
            && (1024..=8 * 1024 * 1024).contains(&self.response_bytes)
            && (128..=64 * 1024).contains(&self.frame_bytes)
            && self.frame_bytes <= self.response_bytes
            && (1..=512).contains(&self.messages)
            && (1..=32_768).contains(&self.max_output_tokens)
            && (1..=256).contains(&self.ingress)
            && (1..=128).contains(&self.requests)
            && self.requests <= self.ingress;
        if valid {
            Ok(())
        } else {
            Err(ConfigError::InvalidLimits)
        }
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Timeouts {
    #[serde(deserialize_with = "milliseconds", rename = "ingress_header_ms")]
    pub(crate) ingress_header: Duration,
    #[serde(deserialize_with = "milliseconds", rename = "connect_ms")]
    pub(crate) connect: Duration,
    #[serde(deserialize_with = "milliseconds", rename = "upstream_header_ms")]
    pub(crate) upstream_header: Duration,
    #[serde(deserialize_with = "milliseconds", rename = "first_event_ms")]
    pub(crate) first_event: Duration,
    #[serde(deserialize_with = "milliseconds", rename = "idle_ms")]
    pub(crate) idle: Duration,
    #[serde(deserialize_with = "milliseconds", rename = "attempt_ms")]
    pub(crate) attempt: Duration,
    #[serde(deserialize_with = "milliseconds", rename = "request_ms")]
    pub(crate) request: Duration,
    #[serde(deserialize_with = "milliseconds", rename = "shutdown_ms")]
    pub(crate) shutdown: Duration,
}

fn milliseconds<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Duration, D::Error> {
    u64::deserialize(de).map(Duration::from_millis)
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            ingress_header: Duration::from_secs(2),
            connect: Duration::from_secs(1),
            upstream_header: Duration::from_secs(3),
            first_event: Duration::from_secs(3),
            idle: Duration::from_secs(5),
            attempt: Duration::from_secs(30),
            request: Duration::from_secs(35),
            shutdown: Duration::from_secs(3),
        }
    }
}

impl Timeouts {
    fn validate(self) -> Result<(), ConfigError> {
        let all = [
            self.ingress_header,
            self.connect,
            self.upstream_header,
            self.first_event,
            self.idle,
            self.attempt,
            self.request,
            self.shutdown,
        ];
        let valid = all
            .into_iter()
            .all(|time| !time.is_zero() && time <= Duration::from_secs(120))
            && self.connect <= self.upstream_header
            && self.upstream_header <= self.attempt
            && self.first_event <= self.attempt
            && self.idle <= self.attempt
            && self.attempt <= self.request;
        if valid {
            Ok(())
        } else {
            Err(ConfigError::InvalidTimeouts)
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum ConfigError {
    #[error("Configuration file not found.")]
    NotFound,
    #[error("Cannot read configuration file ({0}).")]
    Read(io::ErrorKind),
    #[error("Configuration path must refer to a regular file.")]
    NotRegularFile,
    #[error("Configuration file exceeds {MAX_CONFIG_BYTES} bytes.")]
    TooLarge,
    #[error("Configuration file must be UTF-8.")]
    NotUtf8,
    #[error("Invalid TOML or configuration fields near line {line}.")]
    InvalidDocument { line: usize },
    #[error("Configuration must specify version.")]
    MissingVersion,
    #[error("Unsupported configuration version. Expected {SCHEMA_VERSION}.")]
    UnsupportedVersion,
    #[error("Listener must be a loopback IP socket address with a nonzero port.")]
    InvalidListener,
    #[error(
        "Use a literal private or loopback listener and a nonzero port with the trusted TLS proxy policy."
    )]
    InvalidProxyListener,
    #[error(
        "Mock endpoint must be a distinct literal loopback HTTP socket at /v1/chat/completions."
    )]
    InvalidMockEndpoint,
    #[error("Mock credential must use a valid environment variable name.")]
    InvalidCredentialReference,
    #[error("Configure between 1 and 64 valid model aliases and upstream model identifiers.")]
    InvalidModels,
    #[error("Configure between 1 and 64 distinct key IDs and digests with valid alias references.")]
    InvalidKeys,
    #[error(
        "Configure either the legacy mock or 1–64 named provider targets with valid native endpoints and limits."
    )]
    InvalidTargets,
    #[error("Gateway routing limits or retry delays are out of range or contradictory.")]
    InvalidRouting,
    #[error("Ledger storage, budget, or route pricing configuration is invalid.")]
    InvalidLedger,
    #[error("Telemetry configuration is invalid.")]
    InvalidTelemetry,
    #[error("Gateway size or concurrency limits are out of range or contradictory.")]
    InvalidLimits,
    #[error("Gateway timeouts are out of range or contradictory.")]
    InvalidTimeouts,
}

impl ConfigError {
    fn from_io(error: io::Error) -> Self {
        match error.kind() {
            io::ErrorKind::NotFound => Self::NotFound,
            kind => Self::Read(kind),
        }
    }

    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::NotFound => "config_not_found",
            Self::Read(_) => "config_read_failed",
            Self::NotRegularFile => "config_not_regular_file",
            Self::TooLarge => "config_too_large",
            Self::NotUtf8 => "config_not_utf8",
            Self::InvalidDocument { .. } => "config_invalid_document",
            Self::MissingVersion => "config_missing_version",
            Self::UnsupportedVersion => "config_unsupported_version",
            Self::InvalidListener | Self::InvalidProxyListener => "config_invalid_listener",
            Self::InvalidMockEndpoint => "config_invalid_mock_endpoint",
            Self::InvalidCredentialReference => "config_invalid_credential_reference",
            Self::InvalidModels => "config_invalid_models",
            Self::InvalidKeys => "config_invalid_keys",
            Self::InvalidTargets => "config_invalid_targets",
            Self::InvalidRouting => "config_invalid_routing",
            Self::InvalidLedger => "config_invalid_ledger",
            Self::InvalidTelemetry => "config_invalid_telemetry",
            Self::InvalidLimits => "config_invalid_limits",
            Self::InvalidTimeouts => "config_invalid_timeouts",
        }
    }
}

pub(crate) fn read(path: &Path) -> Result<ValidatedConfig, ConfigError> {
    // Check before opening so an accidental FIFO path cannot block on open.
    if !fs::metadata(path).map_err(ConfigError::from_io)?.is_file() {
        return Err(ConfigError::NotRegularFile);
    }

    let mut bytes = Vec::new();
    File::open(path)
        .map_err(ConfigError::from_io)?
        .take(MAX_CONFIG_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(ConfigError::from_io)?;
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(ConfigError::TooLarge);
    }

    let source = std::str::from_utf8(&bytes).map_err(|_| ConfigError::NotUtf8)?;
    let mut config = parse(source)?;
    if let Some(ledger) = &mut config.ledger
        && ledger.path.is_relative()
    {
        ledger.path = path.parent().unwrap_or(Path::new(".")).join(&ledger.path);
    }
    Ok(config)
}

fn parse(source: &str) -> Result<ValidatedConfig, ConfigError> {
    let config: Config = toml::from_str(source).map_err(|error: toml::de::Error| {
        // The parser's message can contain source text and untrusted key names.
        let start = error.span().map_or(0, |span| span.start);
        let line = source.bytes().take(start).filter(|&b| b == b'\n').count() + 1;
        ConfigError::InvalidDocument { line }
    })?;
    let version = config.version.ok_or(ConfigError::MissingVersion)?;
    if version != SCHEMA_VERSION {
        return Err(ConfigError::UnsupportedVersion);
    }

    let listener = config
        .listener
        .as_deref()
        .map_or(Ok(DEFAULT_LISTENER), |input| {
            if config.deployment.trusted_tls_proxy {
                proxy_listener(input).ok_or(ConfigError::InvalidProxyListener)
            } else {
                loopback_socket(input).ok_or(ConfigError::InvalidListener)
            }
        })?;
    let gateway = config
        .gateway
        .map(|settings| settings.validate(listener, config.deployment.public_providers))
        .transpose()?;
    let ledger = config.ledger;
    if ledger.is_none()
        && gateway
            .as_ref()
            .is_some_and(|g| g.targets.iter().any(|t| t.mode == Mode::PublicHttps))
    {
        return Err(ConfigError::InvalidLedger);
    }
    if ledger.as_ref().is_some_and(|ledger| {
        gateway
            .as_ref()
            .is_none_or(|gateway| !ledger.validate(gateway))
    }) {
        return Err(ConfigError::InvalidLedger);
    }
    if !config.telemetry.valid(listener, gateway.as_ref()) {
        return Err(ConfigError::InvalidTelemetry);
    }
    Ok(ValidatedConfig {
        telemetry: config.telemetry,
        listener,
        gateway,
        ledger,
    })
}

pub(crate) fn loopback_socket(input: &str) -> Option<SocketAddr> {
    let address: SocketAddr = input.parse().ok()?;
    (address.ip().is_loopback()
        && address.port() != 0
        && !matches!(address, SocketAddr::V6(address) if address.scope_id() != 0))
    .then_some(address)
}

fn proxy_listener(input: &str) -> Option<SocketAddr> {
    let address: SocketAddr = input.parse().ok()?;
    let ip = address.ip();
    let usable = match ip {
        std::net::IpAddr::V4(v4) => v4.is_loopback() || v4.is_private(),
        std::net::IpAddr::V6(v6) => v6.is_loopback() || v6.is_unique_local(),
    };
    (usable
        && address.port() != 0
        && !ip.is_unspecified()
        && !ip.is_multicast()
        && !matches!(address, SocketAddr::V6(v6) if v6.scope_id() != 0))
    .then_some(address)
}

pub(crate) fn identifier(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.:-".contains(&byte))
}

pub(crate) fn decode_hex_32(input: &str) -> Option<[u8; 32]> {
    if input.len() != 64 {
        return None;
    }
    let mut result = [0; 32];
    let (pairs, _) = input.as_bytes().as_chunks::<2>();
    for (target, pair) in result.iter_mut().zip(pairs) {
        let high = char::from(pair[0]).to_digit(16)?;
        let low = char::from(pair[1]).to_digit(16)?;
        *target = (high * 16 + low) as u8;
    }
    Some(result)
}

pub(crate) fn env_name(env: &str) -> bool {
    env.len() <= 128
        && env
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && env
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

impl GatewaySettings {
    fn validate(
        self,
        listener: SocketAddr,
        allow_public: bool,
    ) -> Result<GatewayConfig, ConfigError> {
        self.limits.validate()?;
        self.timeouts.validate()?;
        let (targets, target_ids, routing, legacy) = match (self.mock, self.targets, self.routing) {
            (Some(mock), None, None) => {
                let endpoint = Mode::Mock
                    .endpoint(&mock.endpoint, ProviderKind::OpenAi, listener)
                    .ok_or(ConfigError::InvalidMockEndpoint)?;
                if !env_name(&mock.credential_env) {
                    return Err(ConfigError::InvalidCredentialReference);
                }
                let config = TargetConfig {
                    mode: Mode::Mock,
                    name: "legacy".to_owned(),
                    kind: ProviderKind::OpenAi,
                    endpoint,
                    credential_env: Some(mock.credential_env),
                    attempts: 1,
                    concurrency: self.limits.requests,
                    breaker: BreakerConfig::default(),
                };
                (
                    vec![config],
                    BTreeMap::new(),
                    RoutingPolicy {
                        max_attempts: 1,
                        ..RoutingPolicy::default()
                    },
                    true,
                )
            }
            (None, Some(settings), routing) if (1..=64).contains(&settings.len()) => {
                let routing = routing.unwrap_or_default();
                if !(1..=16).contains(&routing.max_attempts)
                    || routing.initial_delay.is_zero()
                    || routing.initial_delay > routing.max_delay
                    || routing.max_delay > Duration::from_secs(30)
                    || routing.max_delay >= self.timeouts.request
                {
                    return Err(ConfigError::InvalidRouting);
                }
                let mut targets = Vec::with_capacity(settings.len());
                let mut ids = BTreeMap::new();
                let mut endpoints = BTreeSet::new();
                for (name, target) in settings {
                    if !identifier(&name, 64) {
                        return Err(ConfigError::InvalidTargets);
                    }
                    if target.mode == Mode::PublicHttps && !allow_public {
                        return Err(ConfigError::InvalidTargets);
                    }
                    let config = target.validate(
                        name.clone(),
                        listener,
                        self.limits.requests,
                        routing.max_attempts,
                    )?;
                    if !endpoints.insert(config.endpoint.clone()) {
                        return Err(ConfigError::InvalidTargets);
                    }
                    ids.insert(name, TargetId(targets.len()));
                    targets.push(config);
                }
                (targets, ids, routing, false)
            }
            _ => return Err(ConfigError::InvalidTargets),
        };

        if targets.iter().any(|public| {
            public.mode == Mode::PublicHttps
                && targets.iter().any(|local| {
                    local.mode == Mode::Mock && public.credential_env == local.credential_env
                })
        }) {
            return Err(ConfigError::InvalidCredentialReference);
        }
        if !(1..=64).contains(&self.models.len()) {
            return Err(ConfigError::InvalidModels);
        }
        let mut models = BTreeMap::new();
        for (alias, settings) in self.models {
            if !identifier(&alias, 64) {
                return Err(ConfigError::InvalidModels);
            }
            let settings = match (legacy, settings) {
                (true, ModelSettings::Legacy(model)) => AliasSettings {
                    routes: vec![RouteSettings {
                        target: String::new(),
                        model,
                    }],
                    max_input_bytes: None,
                    max_output_tokens: None,
                    max_messages: None,
                },
                (false, ModelSettings::Routed(settings)) => settings,
                _ => return Err(ConfigError::InvalidModels),
            };
            models.insert(alias, settings.validate(&target_ids, legacy, self.limits)?);
        }

        if self.keys.len() > 64 {
            return Err(ConfigError::InvalidKeys);
        }
        let mut digests = BTreeSet::new();
        let mut keys = BTreeMap::new();
        for (id, key) in self.keys {
            let digest = decode_hex_32(&key.sha256).ok_or(ConfigError::InvalidKeys)?;
            let alias_count = key.aliases.len();
            let aliases: BTreeSet<_> = key.aliases.into_iter().collect();
            let concurrency = key.concurrency.unwrap_or(self.limits.requests);
            if !identifier(&id, 64)
                || !digests.insert(digest)
                || aliases.is_empty()
                || aliases.len() != alias_count
                || aliases.iter().any(|alias| !models.contains_key(alias))
                || !(1..=10_000).contains(&key.rate_per_second)
                || !(1..=10_000).contains(&key.burst)
                || !(1..=self.limits.requests).contains(&concurrency)
            {
                return Err(ConfigError::InvalidKeys);
            }
            keys.insert(
                id,
                KeyConfig {
                    digest,
                    aliases,
                    concurrency,
                    rate_per_second: key.rate_per_second,
                    burst: key.burst,
                },
            );
        }

        Ok(GatewayConfig {
            targets,
            models,
            routing,
            keys,
            limits: self.limits,
            timeouts: self.timeouts,
        })
    }
}

impl TargetSettings {
    fn validate(
        self,
        name: String,
        listener: SocketAddr,
        global: usize,
        total_attempts: u8,
    ) -> Result<TargetConfig, ConfigError> {
        let endpoint = self
            .mode
            .endpoint(&self.endpoint, self.kind, listener)
            .ok_or(ConfigError::InvalidTargets)?;
        match (
            self.kind.credential_prefix(),
            self.credential_env.as_deref(),
        ) {
            (Some(_), Some(env)) if env_name(env) => {}
            (None, None) => {}
            _ => return Err(ConfigError::InvalidCredentialReference),
        }
        let concurrency = self.concurrency.unwrap_or(global);
        if !(1..=total_attempts.min(8)).contains(&self.attempts)
            || !(1..=global).contains(&concurrency)
            || !(1..=128).contains(&self.breaker.window)
            || !(1..=self.breaker.window).contains(&self.breaker.threshold)
            || self.breaker.cooldown.is_zero()
            || self.breaker.cooldown > Duration::from_secs(120)
        {
            return Err(ConfigError::InvalidTargets);
        }
        Ok(TargetConfig {
            mode: self.mode,
            name,
            kind: self.kind,
            endpoint,
            credential_env: self.credential_env,
            attempts: self.attempts,
            concurrency,
            breaker: self.breaker,
        })
    }
}

impl AliasSettings {
    fn validate(
        self,
        targets: &BTreeMap<String, TargetId>,
        legacy: bool,
        limits: Limits,
    ) -> Result<AliasConfig, ConfigError> {
        let max_input_bytes = self.max_input_bytes.unwrap_or(limits.request_bytes);
        let max_output_tokens = self.max_output_tokens.unwrap_or(limits.max_output_tokens);
        let max_messages = self.max_messages.unwrap_or(limits.messages);
        if !(1..=16).contains(&self.routes.len())
            || !(1..=limits.request_bytes).contains(&max_input_bytes)
            || !(1..=limits.max_output_tokens).contains(&max_output_tokens)
            || !(1..=limits.messages).contains(&max_messages)
        {
            return Err(ConfigError::InvalidModels);
        }
        let mut used = BTreeSet::new();
        let mut routes = Vec::with_capacity(self.routes.len());
        for entry in self.routes {
            let target = if legacy {
                TargetId(0)
            } else {
                *targets
                    .get(&entry.target)
                    .ok_or(ConfigError::InvalidModels)?
            };
            let valid_model = if legacy {
                identifier(&entry.model, 128)
            } else {
                !entry.model.is_empty()
                    && entry.model.len() <= 128
                    && entry
                        .model
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_.:-/".contains(&byte))
            };
            if !valid_model || !used.insert(target.0) {
                return Err(ConfigError::InvalidModels);
            }
            routes.push(Route {
                target,
                model: entry.model,
            });
        }
        Ok(AliasConfig {
            routes,
            max_input_bytes,
            max_output_tokens,
            max_messages,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../waybrace.example.toml");
    const LEGACY: &str = r#"
        version=1
        [gateway.mock]
        endpoint="http://127.0.0.1:18081/v1/chat/completions"
        credential_env="WAYBRACE_MOCK_TOKEN"
        [gateway.models]
        demo="mock-text"
        [gateway.keys.local]
        sha256="0000000000000000000000000000000000000000000000000000000000000000"
        aliases=["demo"]
    "#;

    fn parse_listener(source: &str) -> Result<SocketAddr, ConfigError> {
        parse(source).map(|config| config.listener)
    }

    #[test]
    fn minimal_document_uses_loopback_default() {
        let listener = parse_listener("version = 1").unwrap();
        assert_eq!(listener.to_string(), "127.0.0.1:8080");
    }

    #[test]
    fn accepts_explicit_ipv4_and_ipv6_loopback() {
        for expected in ["127.0.0.2:9000", "[::1]:65535"] {
            let actual = parse_listener(&format!("version = 1\nlistener = '{expected}'")).unwrap();
            assert_eq!(actual.to_string(), expected);
        }
    }

    #[test]
    fn rejects_malformed_toml_and_wrong_field_types() {
        for source in ["version = [", "version = '1'", "version = 1\nlistener = 5"] {
            assert!(matches!(
                parse_listener(source),
                Err(ConfigError::InvalidDocument { .. })
            ));
        }
    }

    #[test]
    fn rejects_missing_version() {
        assert!(matches!(
            parse_listener(""),
            Err(ConfigError::MissingVersion)
        ));
    }

    #[test]
    fn rejects_unknown_fields() {
        for source in ["version = 1\nunknown = true", "version = 1\n[unknown]"] {
            assert!(matches!(
                parse_listener(source),
                Err(ConfigError::InvalidDocument { line: 2 })
            ));
        }
    }

    #[test]
    fn rejects_unsupported_version() {
        for version in [0, -1, 2] {
            assert!(matches!(
                parse_listener(&format!("version = {version}")),
                Err(ConfigError::UnsupportedVersion)
            ));
        }
    }

    #[test]
    fn rejects_invalid_or_unsafe_listener_values() {
        for address in [
            "localhost:8080",
            "127.0.0.1",
            "127.0.0.1:0",
            "127.0.0.1:65536",
            "192.0.2.1:8080",
            "0.0.0.0:8080",
            "[::]:8080",
            "[::1%1]:8080",
        ] {
            assert!(matches!(
                parse_listener(&format!("version = 1\nlistener = '{address}'")),
                Err(ConfigError::InvalidListener)
            ));
        }
    }

    #[test]
    fn validates_example_gateway_and_uses_finite_defaults() {
        let parsed = parse(EXAMPLE).unwrap();
        assert!(parsed.ledger.is_some());
        let gateway = parsed.gateway.unwrap();
        assert_eq!(gateway.targets[0].endpoint.host_str(), Some("127.0.0.1"));
        assert_eq!(gateway.models["demo"].routes[0].model, "mock-text");
        assert!(gateway.keys.is_empty());
        assert_eq!(gateway.limits.request_bytes, 64 * 1024);
        assert_eq!(gateway.limits.requests, 16);
        assert_eq!(gateway.timeouts.request, Duration::from_secs(35));
    }

    #[test]
    fn rejects_bad_key_references_duplicate_digests_and_unknown_fields() {
        let bad_reference = LEGACY.replace("aliases=[\"demo\"]", "aliases=[\"absent\"]");
        let duplicate = format!(
            "{LEGACY}\n[gateway.keys.second]\nsha256 = '{}'\naliases = ['demo']\n",
            "0".repeat(64),
        );
        for document in [bad_reference, duplicate] {
            assert!(matches!(parse(&document), Err(ConfigError::InvalidKeys)));
        }
        let unknown = format!("{EXAMPLE}\n[gateway.limits]\nfuture_option = 1\n");
        assert!(matches!(
            parse(&unknown),
            Err(ConfigError::InvalidDocument { .. })
        ));
    }

    #[test]
    fn rejects_contradictory_gateway_bounds_and_its_own_endpoint() {
        for settings in [
            "requests = 33",
            "frame_bytes = 1025\nresponse_bytes = 1024",
            "max_output_tokens = 0",
        ] {
            let document = format!("{EXAMPLE}\n[gateway.limits]\n{settings}\n");
            assert!(matches!(parse(&document), Err(ConfigError::InvalidLimits)));
        }
        for settings in ["connect_ms = 4000", "request_ms = 1", "shutdown_ms = 0"] {
            let document = format!("{EXAMPLE}\n[gateway.timeouts]\n{settings}\n");
            assert!(matches!(
                parse(&document),
                Err(ConfigError::InvalidTimeouts)
            ));
        }
        let own_listener = LEGACY.replace("127.0.0.1:18081", "127.0.0.1:8080");
        assert!(matches!(
            parse(&own_listener),
            Err(ConfigError::InvalidMockEndpoint)
        ));
    }
    #[test]
    fn legacy_configuration_preserves_one_target_and_one_attempt() {
        let gateway = parse(LEGACY).unwrap().gateway.unwrap();
        assert_eq!(gateway.targets.len(), 1);
        assert_eq!(gateway.targets[0].kind, ProviderKind::OpenAi);
        assert_eq!(gateway.targets[0].attempts, 1);
        assert_eq!(gateway.routing.max_attempts, 1);
        assert_eq!(gateway.models["demo"].routes[0].model, "mock-text");
    }

    #[test]
    fn rejects_unknown_duplicate_empty_and_mixed_routes() {
        for document in [
            EXAMPLE.replace("target = \"openai\"", "target = \"missing\""),
            EXAMPLE.replace(
                "target = \"ollama\", model = \"mock-ollama\"",
                "target = \"openai\", model = \"mock-ollama\"",
            ),
            EXAMPLE.replace(
                "routes = [{ target = \"ollama\", model = \"mock-ollama\" }]",
                "routes = []",
            ),
        ] {
            assert!(matches!(parse(&document), Err(ConfigError::InvalidModels)));
        }
        let mixed = format!(
            "{EXAMPLE}\n[gateway.mock]\nendpoint='http://127.0.0.1:1/v1/chat/completions'\ncredential_env='MOCK'\n"
        );
        assert!(matches!(parse(&mixed), Err(ConfigError::InvalidTargets)));
    }

    #[test]
    fn requires_native_loopback_paths_matching_credentials_and_finite_policies() {
        for endpoint in [
            "http://localhost:18081/v1/messages",
            "http://192.0.2.1:18081/v1/messages",
            "https://127.0.0.1:18081/v1/messages",
            "http://127.0.0.1:18081/api/chat",
            "http://127.0.0.1:18081/v1/messages?key=sentinel",
            "http://127.0.0.1:8080/v1/messages",
        ] {
            let document = EXAMPLE.replace("http://127.0.0.1:18081/v1/messages", endpoint);
            assert!(matches!(parse(&document), Err(ConfigError::InvalidTargets)));
        }
        for document in [
            EXAMPLE.replace("credential_env = \"WAYBRACE_ANTHROPIC_MOCK_TOKEN\"", ""),
            EXAMPLE.replace(
                "kind = \"ollama\"",
                "kind = \"ollama\"\ncredential_env='DISALLOWED'",
            ),
        ] {
            assert!(matches!(
                parse(&document),
                Err(ConfigError::InvalidCredentialReference)
            ));
        }
        for document in [
            EXAMPLE.replace("attempts = 2","attempts = 5"),
            EXAMPLE.replace("attempts = 2","attempts = 2\nconcurrency=300"),
            EXAMPLE.replace("[gateway.targets.anthropic]","[gateway.targets.openai.breaker]\nwindow=2\nthreshold=3\n[gateway.targets.anthropic]"),
        ]{
            assert!(matches!(parse(&document),Err(ConfigError::InvalidTargets)));
        }
        let unsupported = EXAMPLE.replace("kind = \"ollama\"", "kind = \"other\"");
        assert!(matches!(
            parse(&unsupported),
            Err(ConfigError::InvalidDocument { .. })
        ));
        assert!(matches!(
            parse(&EXAMPLE.replace("max_delay_ms = 1000", "max_delay_ms = 2")),
            Err(ConfigError::InvalidRouting)
        ));
    }
}

#[cfg(test)]
mod release_tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../waybrace.example.toml");

    fn public() -> String {
        EXAMPLE.replace(
            "endpoint = \"http://127.0.0.1:18081/v1/chat/completions\"",
            "mode = \"public_https\"\nendpoint = \"https://api.openai.com/v1/chat/completions\"",
        )
    }

    #[test]
    fn public_configuration_requires_opt_in_and_accounted_positive_pricing() {
        assert!(matches!(parse(&public()), Err(ConfigError::InvalidTargets)));
        let public = format!("{}\n[deployment]\npublic_providers=true\n", public());
        let config = parse(&public).unwrap();
        assert!(config.ledger.is_some());
        assert!(matches!(
            config
                .gateway
                .unwrap()
                .targets
                .iter()
                .find(|target| target.kind == ProviderKind::OpenAi)
                .unwrap()
                .mode,
            Mode::PublicHttps
        ));
        let (gateway, _) = public.split_once("[ledger]").unwrap();
        let without_ledger = format!("{gateway}\n[deployment]\npublic_providers=true");
        assert!(matches!(
            parse(&without_ledger),
            Err(ConfigError::InvalidLedger)
        ));
        assert!(matches!(
            parse(&public.replace("output_per_million = 2000000", "output_per_million = 0")),
            Err(ConfigError::InvalidLedger)
        ));
        for endpoint in [
            "http://api.openai.com/v1/chat/completions",
            "https://api.openai.com:444/v1/chat/completions",
            "https://api.openai.com.example/v1/chat/completions",
            "https://api.openai.com./v1/chat/completions",
            "https://API.OPENAI.COM/v1/chat/completions",
            "https://user@api.openai.com/v1/chat/completions",
            "https://127.0.0.1/v1/chat/completions",
            "https://api.openai.com/v1/responses",
            "https://api.openai.com/v1/chat/completions?x=1",
            "https://api.openai.com/v1/chat/completions#x",
            "https://api.openai.com/v1/chat/../chat/completions",
        ] {
            let invalid = public.replace("https://api.openai.com/v1/chat/completions", endpoint);
            assert!(
                matches!(parse(&invalid), Err(ConfigError::InvalidTargets)),
                "{endpoint}"
            );
        }
    }

    #[test]
    fn off_host_bind_requires_explicit_proxy_policy_and_ollama_stays_local() {
        assert!(parse("version=1\nlistener='192.168.5.7:8080'").is_err());
        assert!(
            parse("version=1\nlistener='192.168.5.7:8080'\n[deployment]\ntrusted_tls_proxy=true")
                .is_ok()
        );
        for address in [
            "0.0.0.0:8080",
            "203.0.113.2:8080",
            "[::]:8080",
            "[::ffff:127.0.0.1]:8080",
            "224.1.2.3:8080",
        ] {
            assert!(
                parse(&format!(
                    "version=1\nlistener='{address}'\n[deployment]\ntrusted_tls_proxy=true"
                ))
                .is_err()
            );
        }
        let local = EXAMPLE.replace(
            "kind = \"ollama\"",
            "kind = \"ollama\"\nmode = \"local_ollama\"",
        );
        assert!(parse(&local).is_ok());
        assert!(
            parse(&local.replace("127.0.0.1:18081/api/chat", "192.168.1.2:18081/api/chat"))
                .is_err()
        );
        assert!(
            parse(&local.replace(
                "mode = \"local_ollama\"",
                "mode = \"local_ollama\"\ncredential_env='OLLAMA_TOKEN'"
            ))
            .is_err()
        );
    }
}
