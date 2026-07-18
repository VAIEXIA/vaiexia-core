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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Seq(pub u64);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub topic: Topic,
    pub seq: Seq,
    pub payload: serde_json::Value,
}
