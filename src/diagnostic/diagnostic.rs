use crate::diagnostic::Severity;
use serde::{Deserialize, Serialize};
use std::fmt;

/// A severity-tagged, machine-readable message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Diagnostic {
    pub severity: Severity,
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

impl Diagnostic {
    fn new(severity: Severity, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self { severity, code: code.into(), message: message.into(), details: None }
    }
    pub fn info(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(Severity::Info, code, message)
    }
    pub fn warn(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(Severity::Warning, code, message)
    }
    pub fn error(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(Severity::Error, code, message)
    }
    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.details = Some(details);
        self
    }
    pub fn is_fatal(&self) -> bool {
        self.severity == Severity::Error
    }
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostic::{codes, Severity};

    #[test]
    fn warn_constructor_sets_severity_and_code() {
        let d = Diagnostic::warn(codes::API_VERSION_OUTDATED, "newer API available");
        assert_eq!(d.severity, Severity::Warning);
        assert_eq!(d.code, codes::API_VERSION_OUTDATED);
        assert!(d.details.is_none());
    }
    #[test]
    fn error_constructor_marks_failure() {
        let d = Diagnostic::error(codes::UNAUTHENTICATED, "no capability");
        assert_eq!(d.severity, Severity::Error);
    }
    #[test]
    fn with_details_attaches_payload() {
        let d = Diagnostic::error(codes::INVALID_PARAMS, "bad").with_details(serde_json::json!({"field":"name"}));
        assert_eq!(d.details.unwrap()["field"], "name");
    }
    #[test]
    fn roundtrips_through_json() {
        let d = Diagnostic::warn(codes::RATE_LIMIT_SOON, "slow down");
        let s = serde_json::to_string(&d).unwrap();
        let back: Diagnostic = serde_json::from_str(&s).unwrap();
        assert_eq!(back.code, codes::RATE_LIMIT_SOON);
    }
}
