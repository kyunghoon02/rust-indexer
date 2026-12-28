use alloy::transports::{RpcError, TransportError, TransportErrorKind};

/// Why an endpoint did not answer a request.
#[derive(Debug)]
pub enum Failure {
    Timeout,
    Rpc(TransportError),
    /// It does not have this block or its receipts.
    Missing(String),
    /// It does not have the finalized block that another endpoint reported.
    Behind,
    WrongChain {
        host: String,
        actual: u64,
        expected: u64,
    },
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout => write!(f, "no response in time"),
            Self::Rpc(error) => error.fmt(f),
            Self::Missing(what) => write!(f, "node does not have {what}"),
            Self::Behind => write!(f, "node does not have the finalized block"),
            Self::WrongChain {
                host,
                actual,
                expected,
            } => write!(
                f,
                "{host} serves chain {actual}, but chain_id is {expected}"
            ),
        }
    }
}

impl From<TransportError> for Failure {
    fn from(error: TransportError) -> Self {
        Self::Rpc(error)
    }
}

impl Failure {
    /// Kind of failure, for metrics.
    pub fn label(&self) -> &'static str {
        if self.is_rate_limit() {
            "rate_limited"
        } else if self.is_outage() {
            "outage"
        } else {
            "refused"
        }
    }

    /// The same request may work later.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Rpc(RpcError::ErrorResp(payload)) => payload.is_retry_err(),
            Self::Rpc(RpcError::Transport(kind)) if kind.is_retry_err() => true,
            // Behind a load balancer, one node can lag the one that gave the head.
            Self::Missing(_) | Self::Behind => true,
            _ => self.is_outage(),
        }
    }

    pub fn is_rate_limit(&self) -> bool {
        matches!(self, Self::Rpc(_))
            && self.is_transient()
            && !self.is_outage()
            && !self.is_unanswered()
    }

    /// The credentials are wrong or used up, so every request will fail.
    fn is_denied(&self) -> bool {
        match self {
            Self::Rpc(RpcError::Transport(kind)) => matches!(status(kind), Some(401..=403)),
            _ => false,
        }
    }

    /// The endpoint is of no use for now, whatever we ask for.
    pub fn is_unusable(&self) -> bool {
        self.is_outage() || self.is_denied() || matches!(self, Self::Behind)
    }

    /// The node does not want to do this. It may do less.
    pub fn is_refusal(&self) -> bool {
        matches!(self, Self::Rpc(_))
            && !self.is_rate_limit()
            && !self.is_outage()
            && !self.is_denied()
    }

    /// The node could not be reached or is broken, whatever we ask for.
    pub fn is_outage(&self) -> bool {
        match self {
            Self::Timeout => true,
            // Connection failures arrive as `Custom`, which alloy does not retry.
            Self::Rpc(RpcError::Transport(TransportErrorKind::Custom(_))) => true,
            Self::Rpc(RpcError::Transport(kind)) => {
                matches!(status(kind), Some(408 | 500..=599))
            }
            // For example an HTML error page or a truncated body.
            Self::Rpc(RpcError::DeserError { .. } | RpcError::NullResp) => true,
            _ => false,
        }
    }

    /// A batch got no answer for some call. This is also how a single error
    /// without an id arrives, with which some nodes refuse a whole batch.
    fn is_unanswered(&self) -> bool {
        matches!(
            self,
            Self::Rpc(RpcError::Transport(
                TransportErrorKind::MissingBatchResponse(_)
            ))
        )
    }

    /// Whether a log request for fewer blocks could work. Providers word their
    /// limits in many ways, so every refusal counts unless it is clearly about
    /// something else. If that is wrong, a few more requests bring it down to
    /// one block, where the original error is reported.
    pub fn may_be_too_large(&self) -> bool {
        match self {
            // The node was still searching.
            Self::Timeout => true,
            Self::Rpc(RpcError::ErrorResp(payload)) => {
                // Some report too many results with the code for rate limits.
                let message = payload.message.to_lowercase();
                !payload.is_retry_err()
                    || ["results", "range", "response size", "too many logs"]
                        .iter()
                        .any(|phrase| message.contains(phrase))
            }
            Self::Rpc(RpcError::Transport(kind)) => {
                matches!(status(kind), Some(400 | 413 | 422 | 504))
            }
            _ => false,
        }
    }
}

fn status(error: &TransportErrorKind) -> Option<u16> {
    match error {
        TransportErrorKind::HttpError(error)
        | TransportErrorKind::HttpErrorWithRetryAfter { error, .. } => Some(error.status),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use alloy::rpc::json_rpc::ErrorPayload;

    use super::*;

    fn payload(code: i64, message: &'static str) -> Failure {
        Failure::Rpc(RpcError::ErrorResp(ErrorPayload {
            code,
            message: message.into(),
            data: None,
        }))
    }

    /// Responses of public endpoints, recorded in December 2026.
    #[test]
    fn real_refusals_are_recognized() {
        for (code, message) in [
            (35, "ranges over 100 blocks are not supported on free plan"),
            (-32602, "eth_getLogs is limited to 0 - 50 blocks range"),
            (
                -32602,
                "query returns too many logs, narrow your filter: 20000",
            ),
            // This code usually stands for a rate limit.
            (
                -32005,
                "query returned more than 10000 results. Try with this block range [0x1, 0x2].",
            ),
        ] {
            assert!(payload(code, message).may_be_too_large(), "{message}");
        }
        for message in [
            "Rate limit exceeded. To obtain higher limits, please request a personal token",
            "Rate limit exceeded on Nodies public endpoints. For higher limits, create a free account",
        ] {
            let failure = payload(-32005, message);
            assert!(
                failure.is_transient() && !failure.may_be_too_large(),
                "{message}"
            );
            assert!(!failure.is_outage(), "{message}");
        }
        for (code, message) in [
            (
                31,
                "Batch of more than 3 requests are not allowed on free plan",
            ),
            (-32044, "Too many requests in a batch. Max allowed: 10"),
        ] {
            assert!(!payload(code, message).is_outage(), "{message}");
        }
    }

    #[test]
    fn http_errors_are_classified() {
        for (code, transient, outage, too_large) in [
            (400, false, false, true),
            (401, false, false, false),
            (413, false, false, true),
            (429, true, false, false),
            (502, true, true, false),
            (504, true, true, true),
        ] {
            let failure = Failure::Rpc(TransportErrorKind::http_error(code, String::new()));
            assert_eq!(failure.is_transient(), transient, "{code}");
            assert_eq!(failure.is_outage(), outage, "{code}");
            assert_eq!(failure.may_be_too_large(), too_large, "{code}");
        }
    }
}
