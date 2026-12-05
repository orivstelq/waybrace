use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Read};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::Path;
use std::time::Duration;

use serde::Deserialize;
use thiserror::Error;

const MAX_CONFIG_BYTES: usize = 64 * 1024;
const SCHEMA_VERSION: i64 = 1;
const DEFAULT_LISTENER: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8080));

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: Option<i64>,
    listener: Option<String>,
    gateway: Option<GatewaySettings>,
}

pub(crate) struct ValidatedConfig {
    pub(crate) listener: SocketAddr,
    pub(crate) gateway: Option<GatewayConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewaySettings {
    mock: MockSettings,
    models: BTreeMap<String, String>,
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
}

pub(crate) struct GatewayConfig {
    pub(crate) endpoint: reqwest::Url,
    pub(crate) credential_env: String,
    pub(crate) models: BTreeMap<String, String>,
    pub(crate) keys: BTreeMap<String, KeyConfig>,
    pub(crate) limits: Limits,
    pub(crate) timeouts: Timeouts,
}

pub(crate) struct KeyConfig {
    pub(crate) digest: [u8; 32],
    pub(crate) aliases: BTreeSet<String>,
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
        "Mock endpoint must be a distinct literal loopback HTTP socket at /v1/chat/completions."
    )]
    InvalidMockEndpoint,
    #[error("Mock credential must use a valid environment variable name.")]
    InvalidCredentialReference,
    #[error("Configure between 1 and 64 valid model aliases and upstream model identifiers.")]
    InvalidModels,
    #[error("Configure between 1 and 64 distinct key IDs and digests with valid alias references.")]
    InvalidKeys,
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
            Self::InvalidListener => "config_invalid_listener",
            Self::InvalidMockEndpoint => "config_invalid_mock_endpoint",
            Self::InvalidCredentialReference => "config_invalid_credential_reference",
            Self::InvalidModels => "config_invalid_models",
            Self::InvalidKeys => "config_invalid_keys",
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
    parse(source)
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
            loopback_socket(input).ok_or(ConfigError::InvalidListener)
        })?;
    let gateway = config
        .gateway
        .map(|settings| settings.validate(listener))
        .transpose()?;
    Ok(ValidatedConfig { listener, gateway })
}

fn loopback_socket(input: &str) -> Option<SocketAddr> {
    let address: SocketAddr = input.parse().ok()?;
    (address.ip().is_loopback()
        && address.port() != 0
        && !matches!(address, SocketAddr::V6(address) if address.scope_id() != 0))
    .then_some(address)
}

fn identifier(value: &str, max: usize) -> bool {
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

impl GatewaySettings {
    fn validate(self, listener: SocketAddr) -> Result<GatewayConfig, ConfigError> {
        const CHAT_PATH: &str = "/v1/chat/completions";
        let address = self
            .mock
            .endpoint
            .strip_prefix("http://")
            .and_then(|value| value.strip_suffix(CHAT_PATH))
            .and_then(loopback_socket)
            .filter(|&address| address != listener)
            .ok_or(ConfigError::InvalidMockEndpoint)?;
        let endpoint = reqwest::Url::parse(&format!("http://{address}{CHAT_PATH}"))
            .map_err(|_| ConfigError::InvalidMockEndpoint)?;
        let env = &self.mock.credential_env;
        if env.len() > 128
            || !env
                .bytes()
                .next()
                .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
            || !env
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(ConfigError::InvalidCredentialReference);
        }
        if !(1..=64).contains(&self.models.len())
            || self
                .models
                .iter()
                .any(|(alias, model)| !identifier(alias, 64) || !identifier(model, 128))
        {
            return Err(ConfigError::InvalidModels);
        }
        if !(1..=64).contains(&self.keys.len()) {
            return Err(ConfigError::InvalidKeys);
        }
        let mut digests = BTreeSet::new();
        let mut keys = BTreeMap::new();
        for (id, key) in self.keys {
            let digest = decode_hex_32(&key.sha256).ok_or(ConfigError::InvalidKeys)?;
            let alias_count = key.aliases.len();
            let aliases: BTreeSet<_> = key.aliases.into_iter().collect();
            if !identifier(&id, 64)
                || !digests.insert(digest)
                || aliases.is_empty()
                || aliases.len() != alias_count
                || aliases.iter().any(|alias| !self.models.contains_key(alias))
            {
                return Err(ConfigError::InvalidKeys);
            }
            keys.insert(id, KeyConfig { digest, aliases });
        }
        self.limits.validate()?;
        self.timeouts.validate()?;
        Ok(GatewayConfig {
            endpoint,
            credential_env: self.mock.credential_env,
            models: self.models,
            keys,
            limits: self.limits,
            timeouts: self.timeouts,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../waybrace.example.toml");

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
        let gateway = parsed.gateway.unwrap();
        assert_eq!(gateway.endpoint.host_str(), Some("127.0.0.1"));
        assert_eq!(gateway.models["demo"], "mock-text");
        assert!(gateway.keys["local"].aliases.contains("demo"));
        assert_eq!(gateway.limits.request_bytes, 64 * 1024);
        assert_eq!(gateway.limits.requests, 16);
        assert_eq!(gateway.timeouts.request, Duration::from_secs(35));
    }

    #[test]
    fn rejects_bad_key_references_duplicate_digests_and_unknown_fields() {
        let bad_reference = EXAMPLE.replace("aliases = [\"demo\"]", "aliases = [\"absent\"]");
        let duplicate = format!(
            "{EXAMPLE}\n[gateway.keys.second]\nsha256 = '{}'\naliases = ['demo']\n",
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
        let own_listener = EXAMPLE.replace("127.0.0.1:18081", "127.0.0.1:8080");
        assert!(matches!(
            parse(&own_listener),
            Err(ConfigError::InvalidMockEndpoint)
        ));
    }
}
