use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Topic(String);

impl Topic {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Iterate over dot-separated segments of the topic string.
    pub fn segments(&self) -> impl Iterator<Item = &str> {
        self.0.split('.')
    }

    /// The first dot-separated segment (the "namespace" / base name).
    pub fn base(&self) -> &str {
        self.0.split('.').next().unwrap_or(&self.0)
    }

    /// The nth dot-separated segment (0-based), or `None` if out of bounds.
    pub fn param(&self, n: usize) -> Option<&str> {
        self.0.split('.').nth(n)
    }

    /// Build a `Method` name representing a subscribe auth check for this topic.
    ///
    /// Produces `<base>.subscribe` if that is a valid `Method` (2–3 segments of
    /// lowercase ascii), otherwise falls back to the fixed `topic.subscribe`.
    pub fn to_subscribe_method(&self) -> crate::protocol::Method {
        let candidate = format!("{}.subscribe", self.base());
        crate::protocol::Method::new(&candidate)
            .unwrap_or_else(|_| crate::protocol::Method::new("topic.subscribe").unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_returns_first_segment() {
        let t = Topic::new("server.logs.verbose");
        assert_eq!(t.base(), "server");
    }

    #[test]
    fn base_single_segment() {
        let t = Topic::new("server");
        assert_eq!(t.base(), "server");
    }

    #[test]
    fn segments_yields_all_parts() {
        let t = Topic::new("vpn.peer.42");
        let segs: Vec<&str> = t.segments().collect();
        assert_eq!(segs, vec!["vpn", "peer", "42"]);
    }

    #[test]
    fn param_returns_nth_segment() {
        let t = Topic::new("vpn.peer.42");
        assert_eq!(t.param(0), Some("vpn"));
        assert_eq!(t.param(1), Some("peer"));
        assert_eq!(t.param(2), Some("42"));
        assert_eq!(t.param(3), None);
    }

    #[test]
    fn to_subscribe_method_uses_base_segment() {
        let t = Topic::new("server.logs");
        let m = t.to_subscribe_method();
        assert_eq!(m.as_str(), "server.subscribe");
    }

    #[test]
    fn to_subscribe_method_falls_back_for_invalid_base() {
        // A base like "My-Topic" (uppercase, hyphen) can't form a valid Method segment.
        let t = Topic::new("My-Topic.logs");
        let m = t.to_subscribe_method();
        assert_eq!(m.as_str(), "topic.subscribe");
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Seq(pub u64);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub topic: Topic,
    pub seq: Seq,
    pub payload: serde_json::Value,
}
