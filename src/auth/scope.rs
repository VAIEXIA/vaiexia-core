use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Scope(String);

impl Scope {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeSet(HashSet<Scope>);

impl ScopeSet {
    pub fn contains(&self, scope: &Scope) -> bool {
        self.0.contains(scope)
    }
}

impl<S: Into<String>> FromIterator<S> for ScopeSet {
    fn from_iter<I: IntoIterator<Item = S>>(iter: I) -> Self {
        Self(iter.into_iter().map(Scope::new).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scopeset_contains_exact() {
        let set = ScopeSet::from_iter(["server.read", "server.services.write"]);
        assert!(set.contains(&Scope::new("server.read")));
        assert!(!set.contains(&Scope::new("vpn.admin")));
    }
}
