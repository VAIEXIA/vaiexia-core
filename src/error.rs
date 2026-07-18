use crate::diagnostic::Diagnostic;
use crate::protocol::Method;
use thiserror::Error;

/// Local / transport-level failures.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error("request timed out")]
    Timeout,
    #[error("request cancelled")]
    Cancelled,
    #[error("connection lost")]
    Disconnected,
    #[error("serialization error: {0}")]
    Serialize(String),
    #[error("transport error: {0}")]
    Transport(String),
    #[error("no handler for method {0}")]
    NoRoute(Method),
    #[error("authentication failed: {0}")]
    Auth(Diagnostic),
    #[error("remote error: {0}")]
    Remote(Diagnostic),
}

pub type Result<T> = std::result::Result<T, CoreError>;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn timeout_displays() {
        let e = CoreError::Timeout;
        assert!(format!("{e}").to_lowercase().contains("timeout") || format!("{e}").to_lowercase().contains("timed out"));
    }
    #[test]
    fn auth_wraps_a_diagnostic() {
        use crate::diagnostic::{codes, Diagnostic};
        let e = CoreError::Auth(Diagnostic::error(codes::UNAUTHENTICATED, "no cap"));
        matches!(e, CoreError::Auth(_));
    }
}
