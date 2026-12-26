//! Why a provider read of canonical delivery failed, which decides how it is tried again.

use std::fmt;

use super::super::runtime::AmmReadClass;
use crate::alloy_provider::transport::{RpcError, TransportError, TransportErrorKind};

/// A failed provider read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AmmReadError {
    /// How the read failed.
    pub class: AmmReadClass,
    /// The provider's text; it can name the endpoint URL.
    pub message: String,
}

impl AmmReadError {
    /// A read the node did not answer in time.
    pub(crate) fn unanswered(message: impl Into<String>) -> Self {
        Self {
            class: AmmReadClass::Unanswered,
            message: message.into(),
        }
    }

    /// The typed failure of the read called `read`.
    pub(crate) fn rpc(read: &str, error: &TransportError) -> Self {
        let class = match error {
            RpcError::ErrorResp(payload) => class_of_code(payload.code),
            RpcError::Transport(TransportErrorKind::HttpError(http)) => {
                match class_of_code(i64::from(http.status)) {
                    AmmReadClass::Unanswered => AmmReadClass::Unanswered,
                    _ => AmmReadClass::Errored,
                }
            }
            RpcError::Transport(_) => AmmReadClass::Unanswered,
            _ => AmmReadClass::Errored,
        };

        Self {
            class,
            message: format!("{read} failed: {error}"),
        }
    }

    /// A failure the cache's subscriber kept only as text.
    pub(crate) fn text(message: &str) -> Self {
        // Only an answered request carries a code; everything else is the transport failing
        let code = message.split_once("error code ").and_then(|(_, rest)| {
            let digits = rest.split(':').next()?;
            digits.trim().parse().ok()
        });

        Self {
            class: code.map_or(AmmReadClass::Unanswered, class_of_code),
            message: message.to_owned(),
        }
    }
}

impl fmt::Display for AmmReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)
    }
}

/// The class of a JSON-RPC error code or HTTP status.
fn class_of_code(code: i64) -> AmmReadClass {
    match code {
        -32602..=-32600 => AmmReadClass::Rejected,
        429 | 500..=599 => AmmReadClass::Unanswered,
        _ => AmmReadClass::Errored,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_and_statuses_fall_into_their_classes() {
        use AmmReadClass::{Errored, Rejected, Unanswered};
        let text = |code: i64| {
            let message =
                format!("provider error: server returned an error response: error code {code}: no");
            AmmReadError::text(&message).class
        };
        let http = |status| {
            let error = TransportErrorKind::http_error(status, String::new());
            AmmReadError::rpc("read", &error).class
        };

        assert_eq!([-32600, -32601, -32602].map(text), [Rejected; 3]);
        assert_eq!([429, 503].map(text), [Unanswered; 2]);
        assert_eq!([-32000, -32005, -32603].map(text), [Errored; 3]);
        assert_eq!([429, 502].map(http), [Unanswered; 2]);
        assert_eq!(http(400), Errored);
        assert_eq!(
            AmmReadError::text("provider error: connection reset").class,
            Unanswered
        );
    }
}
