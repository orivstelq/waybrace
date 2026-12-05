use std::time::Duration;

use crate::api_error::ApiError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FailureKind {
    Transport,
    Timeout,
    Throttled,
    Server,
    Authentication,
    Capability,
    Malformed,
    Unsupported,
    NativeError,
    Saturated,
    Open,
    Cancelled,
    Internal,
    Budget,
    Ledger,
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, serde::Deserialize, serde::Serialize,
)]
#[serde(deny_unknown_fields)]
#[error("Upstream attempt failed.")]
pub(crate) struct Failure {
    pub(crate) kind: FailureKind,
    pub(crate) retry_after: Option<Duration>,
}

impl From<FailureKind> for Failure {
    fn from(kind: FailureKind) -> Self {
        Self {
            kind,
            retry_after: None,
        }
    }
}

impl FailureKind {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Transport => "transport",
            Self::Timeout => "timeout",
            Self::Throttled => "throttled",
            Self::Server => "server",
            Self::Authentication => "authentication",
            Self::Capability => "capability",
            Self::Malformed => "malformed",
            Self::Unsupported => "unsupported",
            Self::NativeError => "native_error",
            Self::Saturated => "saturated",
            Self::Open => "open",
            Self::Cancelled => "cancelled",
            Self::Internal => "internal",
            Self::Budget => "budget",
            Self::Ledger => "ledger",
        }
    }

    pub(crate) fn retryable(self) -> bool {
        matches!(self, Self::Transport | Self::Throttled | Self::Server)
    }

    pub(crate) fn stops_routing(self) -> bool {
        matches!(
            self,
            Self::Cancelled | Self::Internal | Self::Ledger | Self::Budget
        )
    }

    pub(crate) fn breaker_failure(self) -> bool {
        self.retryable()
            || matches!(
                self,
                Self::Timeout | Self::Malformed | Self::Unsupported | Self::NativeError
            )
    }

    pub(crate) fn public(self) -> ApiError {
        match self {
            Self::Transport
            | Self::Server
            | Self::Throttled
            | Self::Saturated
            | Self::Open
            | Self::Cancelled => ApiError::UpstreamUnavailable,
            Self::Timeout => ApiError::UpstreamTimeout,
            Self::Internal => ApiError::Internal,
            Self::Budget => ApiError::BudgetExceeded,
            Self::Ledger => ApiError::LedgerUnavailable,
            Self::Authentication
            | Self::Capability
            | Self::Malformed
            | Self::Unsupported
            | Self::NativeError => ApiError::UpstreamResponse,
        }
    }
}
