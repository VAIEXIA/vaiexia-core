use serde::{Deserialize, Serialize};
use std::fmt;

/// An opaque bearer capability token. Secret never shown by Debug/Display.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capability(String);

impl Capability {
    pub fn new(token: impl Into<String>) -> Self {
        Self(token.into())
    }
    pub fn reveal(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Capability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Capability(***)")
    }
}

impl fmt::Display for Capability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "***")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn debug_and_display_redact_the_secret() {
        let c = Capability::new("super-secret-token");
        assert!(!format!("{c:?}").contains("super-secret-token"));
        assert!(!format!("{c}").contains("super-secret-token"));
    }
    #[test]
    fn exposes_secret_only_via_explicit_reveal() {
        let c = Capability::new("tok");
        assert_eq!(c.reveal(), "tok");
    }
}
