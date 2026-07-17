use crate::error::{CoreError, Result};
use serde::{Deserialize, Serialize};
use std::fmt;

/// A namespaced method name: `namespace.resource.action` (2–3 lower-snake segments).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Method(String);

impl Method {
    pub fn new(s: impl Into<String>) -> Result<Self> {
        let s = s.into();
        let segs: Vec<&str> = s.split('.').collect();
        let ok = (2..=3).contains(&segs.len())
            && segs.iter().all(|seg| {
                !seg.is_empty() && seg.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            });
        if ok {
            Ok(Self(s))
        } else {
            Err(CoreError::Serialize(format!("invalid method name: {s}")))
        }
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Method {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for Method {
    type Error = CoreError;
    fn try_from(s: String) -> Result<Self> {
        Method::new(s)
    }
}

impl From<Method> for String {
    fn from(m: Method) -> String {
        m.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn accepts_valid_namespaced_method() {
        assert!(Method::new("server.services.list").is_ok());
        assert!(Method::new("vpn.peers.create").is_ok());
    }
    #[test]
    fn rejects_bad_shapes() {
        assert!(Method::new("single").is_err());
        assert!(Method::new("Server.Services.List").is_err());
        assert!(Method::new("a..b").is_err());
    }
}
