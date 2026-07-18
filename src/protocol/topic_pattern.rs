//! Pattern matching for `Topic` values.
//!
//! A `TopicPattern` is a dot-separated pattern where:
//! - Literal segments must match exactly (case-sensitive).
//! - `*` matches any single segment without capturing it.
//! - `{name}` captures a single segment under the key `name`.
//!
//! Length must match exactly (no partial prefix matching).
//!
//! # Examples
//!
//! ```
//! use vaiexia_core::protocol::{Topic, TopicPattern};
//!
//! let p = TopicPattern::new("vpn.peer.*");
//! let t = Topic::new("vpn.peer.42");
//! let caps = p.matches(&t).unwrap();
//! assert!(caps.get("_").is_none()); // wildcard, not captured
//!
//! let p2 = TopicPattern::new("service.status.{unit}");
//! let t2 = Topic::new("service.status.wg0");
//! let caps2 = p2.matches(&t2).unwrap();
//! assert_eq!(caps2.get("unit"), Some("wg0"));
//! ```

use std::collections::HashMap;

use crate::protocol::Topic;

/// A named capture from a `TopicPattern` match.
///
/// Behaves like a simple `HashMap<String, String>`; use [`Captures::get`] to
/// look up values by the capture name defined in `{name}` pattern segments.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Captures(HashMap<String, String>);

impl Captures {
    /// Look up the value of a named capture, or `None` if not present.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(|s| s.as_str())
    }
}

/// A dot-separated topic pattern supporting `*` wildcards and `{name}` captures.
///
/// Construct with [`TopicPattern::new`]; match against a [`Topic`] using
/// [`TopicPattern::matches`].
#[derive(Debug, Clone)]
pub struct TopicPattern {
    segments: Vec<Segment>,
}

#[derive(Debug, Clone)]
enum Segment {
    /// A literal segment that must match exactly.
    Literal(String),
    /// `*` — matches any single segment; does not produce a capture.
    Wildcard,
    /// `{name}` — matches any single segment and captures it under `name`.
    Capture(String),
}

impl TopicPattern {
    /// Parse a pattern string.
    ///
    /// Segments are separated by `.`. Each segment is one of:
    /// - A `{name}` capture
    /// - `*` wildcard
    /// - A literal string
    pub fn new(pattern: &str) -> Self {
        let segments = pattern
            .split('.')
            .map(|seg| {
                if seg == "*" {
                    Segment::Wildcard
                } else if seg.starts_with('{') && seg.ends_with('}') && seg.len() > 2 {
                    Segment::Capture(seg[1..seg.len() - 1].to_owned())
                } else {
                    Segment::Literal(seg.to_owned())
                }
            })
            .collect();
        Self { segments }
    }

    /// Try to match `topic` against this pattern.
    ///
    /// Returns `Some(Captures)` if the topic matches (captures may be empty for
    /// patterns with no `{name}` segments), or `None` on length mismatch or
    /// literal mismatch.
    pub fn matches(&self, topic: &Topic) -> Option<Captures> {
        let topic_segs: Vec<&str> = topic.segments().collect();

        if topic_segs.len() != self.segments.len() {
            return None;
        }

        let mut caps = Captures::default();

        for (pattern_seg, topic_seg) in self.segments.iter().zip(topic_segs.iter()) {
            match pattern_seg {
                Segment::Literal(lit) => {
                    if lit != topic_seg {
                        return None;
                    }
                }
                Segment::Wildcard => {
                    // Matches anything; no capture.
                }
                Segment::Capture(name) => {
                    caps.0.insert(name.clone(), (*topic_seg).to_owned());
                }
            }
        }

        Some(caps)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_literal_match() {
        let p = TopicPattern::new("server.logs");
        let t = Topic::new("server.logs");
        assert!(p.matches(&t).is_some());
    }

    #[test]
    fn exact_literal_mismatch() {
        let p = TopicPattern::new("server.logs");
        let t = Topic::new("server.metrics");
        assert!(p.matches(&t).is_none());
    }

    #[test]
    fn length_mismatch_returns_none() {
        let p = TopicPattern::new("vpn.peer.*");
        let t = Topic::new("vpn.peer");
        assert!(p.matches(&t).is_none());
    }

    #[test]
    fn wildcard_matches_any_segment() {
        let p = TopicPattern::new("vpn.peer.*");
        assert!(p.matches(&Topic::new("vpn.peer.42")).is_some());
        assert!(p.matches(&Topic::new("vpn.peer.alice")).is_some());
    }

    #[test]
    fn wildcard_does_not_capture() {
        let p = TopicPattern::new("vpn.peer.*");
        let caps = p.matches(&Topic::new("vpn.peer.42")).unwrap();
        assert_eq!(caps.get("42"), None); // no capture
        assert_eq!(caps.get("_"), None);
    }

    #[test]
    fn named_capture_extracts_segment() {
        let p = TopicPattern::new("service.status.{unit}");
        let caps = p.matches(&Topic::new("service.status.wg0")).unwrap();
        assert_eq!(caps.get("unit"), Some("wg0"));
    }

    #[test]
    fn named_capture_mismatch_on_literal() {
        let p = TopicPattern::new("service.status.{unit}");
        // "vpn.peer.wg0" doesn't match "service.status.{unit}" (literal mismatch)
        assert!(p.matches(&Topic::new("vpn.peer.wg0")).is_none());
    }

    #[test]
    fn multiple_captures() {
        let p = TopicPattern::new("{ns}.{resource}.{id}");
        let caps = p.matches(&Topic::new("vpn.peer.42")).unwrap();
        assert_eq!(caps.get("ns"), Some("vpn"));
        assert_eq!(caps.get("resource"), Some("peer"));
        assert_eq!(caps.get("id"), Some("42"));
    }

    #[test]
    fn mixed_literal_wildcard_capture() {
        let p = TopicPattern::new("vpn.*.{id}");
        let caps = p.matches(&Topic::new("vpn.peer.42")).unwrap();
        assert_eq!(caps.get("id"), Some("42"));
    }

    #[test]
    fn flat_topic_with_no_params() {
        // Existing flat topic usage: exact literal pattern
        let p = TopicPattern::new("server.logs");
        assert!(p.matches(&Topic::new("server.logs")).is_some());
        assert!(p.matches(&Topic::new("server.logs.extra")).is_none());
    }
}
