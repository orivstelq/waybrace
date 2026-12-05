use std::{
    net::{IpAddr, SocketAddr, ToSocketAddrs},
    sync::Arc,
    time::Duration,
};

use reqwest::{
    Url,
    dns::{Addrs, Name, Resolve, Resolving},
};
use serde::Deserialize;
use tokio::{sync::Semaphore, time::timeout};

use crate::provider::ProviderKind;

const MAX_ADDRESSES: usize = 16;
const DNS_WORKERS: usize = 16;

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Mode {
    #[default]
    Mock,
    LocalOllama,
    PublicHttps,
}

impl Mode {
    pub(crate) fn endpoint(
        self,
        input: &str,
        kind: ProviderKind,
        listener: SocketAddr,
    ) -> Option<Url> {
        match self {
            Self::PublicHttps => {
                let host = official_host(kind)?;
                let path = kind.path();
                let expected = format!("https://{host}{path}");
                // Check the raw spelling as well as the parsed URL. This
                // rules out alternate authorities and URL normalization tricks.
                (input == expected || input == format!("https://{host}:443{path}"))
                    .then(|| Url::parse(&expected).ok())
                    .flatten()
            }
            Self::Mock | Self::LocalOllama => {
                if self == Self::LocalOllama && kind != ProviderKind::Ollama {
                    return None;
                }
                let path = kind.path();
                let address = input
                    .strip_prefix("http://")?
                    .strip_suffix(path)
                    .and_then(crate::config::loopback_socket)
                    .filter(|&address| address != listener)?;
                Url::parse(&format!("http://{address}{path}")).ok()
            }
        }
    }
}

fn official_host(kind: ProviderKind) -> Option<&'static str> {
    match kind {
        ProviderKind::OpenAi => Some("api.openai.com"),
        ProviderKind::Anthropic => Some("api.anthropic.com"),
        ProviderKind::Ollama => None,
    }
}

pub(crate) fn literal_socket(url: &Url) -> Option<SocketAddr> {
    use reqwest::Url;
    let host = url.host_str()?;
    let ip = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<IpAddr>()
        .ok()?;
    Some(SocketAddr::new(ip, Url::port_or_known_default(url)?))
}

#[derive(Clone, Copy, Debug, thiserror::Error)]
pub(crate) enum DnsError {
    #[error("Provider DNS answer is outside the permitted destination policy.")]
    Unsafe,
    #[error("Provider DNS resolution is unavailable.")]
    Unavailable,
    #[error("Provider DNS resolution exceeded its deadline.")]
    Timeout,
}

pub(crate) struct Resolver {
    permits: Arc<Semaphore>,
    deadline: Duration,
    #[cfg(test)]
    fixture: Option<Arc<Fixture>>,
}

#[cfg(test)]
pub(crate) struct Fixture {
    pub(crate) lookup: Box<dyn Fn() -> Vec<SocketAddr> + Send + Sync>,
    pub(crate) approved_socket: SocketAddr,
}

impl Resolver {
    pub(crate) fn new(deadline: Duration) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(DNS_WORKERS)),
            deadline: deadline.min(Duration::from_secs(2)),
            #[cfg(test)]
            fixture: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn fixture(deadline: Duration, fixture: Fixture) -> Self {
        Self {
            fixture: Some(Arc::new(fixture)),
            ..Self::new(deadline)
        }
    }
}

impl Resolve for Resolver {
    fn resolve(&self, name: Name) -> Resolving {
        let deadline = self.deadline;
        let permit = self.permits.clone().try_acquire_owned();
        #[cfg(test)]
        let fixture = self.fixture.clone();
        Box::pin(async move {
            let host = name.as_str();
            if ![ProviderKind::OpenAi, ProviderKind::Anthropic]
                .into_iter()
                .any(|kind| official_host(kind) == Some(host))
            {
                return Err(DnsError::Unsafe.into());
            }
            let permit = permit.map_err(|_| DnsError::Unavailable)?;
            #[cfg(test)]
            if let Some(fixture) = fixture {
                // Only test code translates a validated public result to an
                // ephemeral socket. Validation always precedes translation.
                let addresses = approved((fixture.lookup)().into_iter())?;
                let results = addresses.into_iter().map(move |_| fixture.approved_socket);
                return Ok(Box::new(results) as Addrs);
            }
            // An operating-system DNS call can outlive its cancelled waiter.
            // Its permit belongs to the worker until getaddrinfo actually exits.
            let worker = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                // An absolute DNS name avoids search-suffix expansion.
                // Reqwest retains the original hostname for TLS and HTTP.
                let lookup_name = format!("{}.", name.as_str());
                let results = (lookup_name.as_str(), 0)
                    .to_socket_addrs()
                    .map_err(|_| DnsError::Unavailable)?;
                approved(results)
            });
            let addresses = timeout(deadline, worker)
                .await
                .map_err(|_| DnsError::Timeout)?
                .map_err(|_| DnsError::Unavailable)??;
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

fn approved(results: impl Iterator<Item = SocketAddr>) -> Result<Vec<SocketAddr>, DnsError> {
    let mut addresses = Vec::new();
    for (i, address) in results.enumerate() {
        if i == MAX_ADDRESSES
            || !public_ip(address.ip())
            || matches!(address, SocketAddr::V6(v6) if v6.scope_id() != 0 || v6.flowinfo() != 0)
        {
            return Err(DnsError::Unsafe);
        }
        let canonical = SocketAddr::new(address.ip(), 0);
        if !addresses.contains(&canonical) {
            addresses.push(canonical);
        }
    }
    if addresses.is_empty() {
        return Err(DnsError::Unavailable);
    }
    Ok(addresses)
}

// Based on IANA's IPv4/IPv6 Special-Purpose Address Registries. Reject the
// whole special-purpose allocation, including globally reachable exceptions.
fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => match ip.octets() {
            [0 | 10 | 127, ..] | [100, 64..=127, ..] | [169, 254, ..]
            | [172, 16..=31, ..] | [192, 168, ..] | [192, 0, 0 | 2, _]
            | [192, 31, 196, _] | [192, 52, 193, _] | [192, 88, 99, _]
            | [192, 175, 48, _] | [198, 18 | 19, ..] | [198, 51, 100, _]
            | [203, 0, 113, _] | [224..=255, ..]
            // Azure platform virtual IP. Other common metadata destinations
            // fall in the link-local, shared, or IPv6 ULA ranges above/below.
            | [168, 63, 129, 16] => false,
            _ => true,
        },
        IpAddr::V6(ip) => match ip.segments() {
            // Outside global unicast are mapped IPv4, translation, ULA,
            // link-local, multicast, and other special ranges.
            [0x2000..=0x3fff, ..] => !matches!(
                ip.segments(),
                [0x2001, 0x0000..=0x01ff | 0x0db8, ..]
                    | [0x2002 | 0x3fff, ..]
                    | [0x2620, 0x004f, 0x8000, ..]
            ),
            _ => false,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_special_use_mixed_scoped_and_oversized_answers() {
        for ip in [
            "0.0.0.0",
            "10.1.2.3",
            "100.100.100.200",
            "127.0.0.1",
            "169.254.169.254",
            "168.63.129.16",
            "172.16.0.1",
            "192.168.0.1",
            "192.0.0.9",
            "192.0.2.55",
            "192.88.99.1",
            "198.18.0.7",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "240.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:8.8.8.8",
            "::ffff:127.0.0.1",
            "64:ff9b::7f00:1",
            "100::1",
            "2001::1",
            "2001:2::2",
            "2001:db8::1",
            "2002:7f00:1::1",
            "3fff::1",
            "fc00::1",
            "fd00:ec2::254",
            "fe80::1",
            "ff02::1",
        ] {
            assert!(!public_ip(ip.parse().unwrap()), "{ip}");
        }
        let v4 = "8.8.8.8:53".parse().unwrap();
        let v6 = "[2606:4700:4700::1111]:42".parse().unwrap();
        assert_eq!(
            approved([v4, v6, v4].into_iter()).unwrap(),
            [
                "8.8.8.8:0".parse().unwrap(),
                "[2606:4700:4700::1111]:0".parse().unwrap()
            ]
        );
        for rejected in [
            vec![v4, "127.0.0.1:443".parse().unwrap()],
            vec!["[2606:4700::1%4]:0".parse().unwrap()],
            vec![v4; MAX_ADDRESSES + 1],
        ] {
            assert!(matches!(
                approved(rejected.into_iter()),
                Err(DnsError::Unsafe)
            ));
        }
        assert!(matches!(
            approved(std::iter::empty()),
            Err(DnsError::Unavailable)
        ));
    }
}
