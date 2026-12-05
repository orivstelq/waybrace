use std::fs::{self, File};
use std::io::{self, Read};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::Path;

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
        }
    }
}

pub(crate) fn read_listener(path: &Path) -> Result<SocketAddr, ConfigError> {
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
    parse_listener(source)
}

fn parse_listener(source: &str) -> Result<SocketAddr, ConfigError> {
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

    let Some(listener) = config.listener else {
        return Ok(DEFAULT_LISTENER);
    };
    let address: SocketAddr = listener.parse().map_err(|_| ConfigError::InvalidListener)?;
    if !address.ip().is_loopback()
        || address.port() == 0
        || matches!(address, SocketAddr::V6(address) if address.scope_id() != 0)
    {
        return Err(ConfigError::InvalidListener);
    }

    Ok(address)
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
