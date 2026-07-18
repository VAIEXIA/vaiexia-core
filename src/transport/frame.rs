//! The WebSocket multiplexing envelope: one socket carries subscribe requests,
//! events, and liveness pings.

use crate::diagnostic::Diagnostic;
use crate::protocol::{Event, Topic};
use serde::{Deserialize, Serialize};

/// A single frame on the `/ws` socket.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Frame {
    /// client → server: start receiving events for a topic.
    ///
    /// The optional `filter` carries an arbitrary JSON value that the server MAY
    /// use to narrow which events are forwarded (semantics are server-defined).
    /// Old peers that omit the field are handled transparently via `#[serde(default)]`.
    Subscribe {
        topic: Topic,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<serde_json::Value>,
    },
    /// client → server: stop receiving events for a topic.
    Unsubscribe { topic: Topic },
    /// server → client: an event on a subscribed topic.
    Event(Event),
    /// server → client: subscription was denied by the server's auth verifier.
    SubscribeError { topic: Topic, error: Diagnostic },
    /// either direction: liveness heartbeat.
    Ping,
    Pong,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostic::{codes, Diagnostic};
    use crate::protocol::{Event, Seq, Topic};

    #[test]
    fn subscribe_frame_roundtrips() {
        let f = Frame::Subscribe { topic: Topic::new("server.logs"), filter: None };
        let s = serde_json::to_string(&f).unwrap();
        let back: Frame = serde_json::from_str(&s).unwrap();
        assert!(matches!(back, Frame::Subscribe { .. }));
    }

    #[test]
    fn subscribe_with_filter_roundtrips() {
        let filter = serde_json::json!({"severity": "error"});
        let f = Frame::Subscribe { topic: Topic::new("server.logs"), filter: Some(filter.clone()) };
        let s = serde_json::to_string(&f).unwrap();
        let back: Frame = serde_json::from_str(&s).unwrap();
        match back {
            Frame::Subscribe { topic, filter: Some(got_filter) } => {
                assert_eq!(topic.as_str(), "server.logs");
                assert_eq!(got_filter, filter);
            }
            other => panic!("expected Subscribe with filter, got {:?}", other),
        }
    }

    #[test]
    fn subscribe_without_filter_parses_from_old_wire_format() {
        // Simulate an older peer that omits the `filter` field entirely.
        let json = r#"{"kind":"subscribe","topic":"server.logs"}"#;
        let back: Frame = serde_json::from_str(json).unwrap();
        match back {
            Frame::Subscribe { topic, filter } => {
                assert_eq!(topic.as_str(), "server.logs");
                assert!(filter.is_none(), "old wire format should deserialise to None filter");
            }
            other => panic!("expected Subscribe, got {:?}", other),
        }
    }

    #[test]
    fn subscribe_error_frame_roundtrips() {
        let topic = Topic::new("server.logs");
        let error = Diagnostic::error(codes::FORBIDDEN, "subscription denied");
        let f = Frame::SubscribeError { topic: topic.clone(), error: error.clone() };
        let s = serde_json::to_string(&f).unwrap();
        let back: Frame = serde_json::from_str(&s).unwrap();
        match back {
            Frame::SubscribeError { topic: t, error: e } => {
                assert_eq!(t.as_str(), "server.logs");
                assert_eq!(e.code, codes::FORBIDDEN);
            }
            other => panic!("expected SubscribeError, got {:?}", other),
        }
    }

    #[test]
    fn event_frame_roundtrips() {
        let f = Frame::Event(Event {
            topic: Topic::new("server.logs"),
            seq: Seq(1),
            payload: serde_json::json!("hi"),
        });
        let s = serde_json::to_string(&f).unwrap();
        let back: Frame = serde_json::from_str(&s).unwrap();
        assert!(matches!(back, Frame::Event(_)));
    }

    #[test]
    fn unsubscribe_frame_roundtrips() {
        let f = Frame::Unsubscribe { topic: Topic::new("server.logs") };
        let s = serde_json::to_string(&f).unwrap();
        let back: Frame = serde_json::from_str(&s).unwrap();
        assert!(matches!(back, Frame::Unsubscribe { .. }));
        // verify the topic survives
        if let Frame::Unsubscribe { topic } = back {
            assert_eq!(topic.as_str(), "server.logs");
        }
    }

    #[test]
    fn ping_pong_roundtrips() {
        let ping = Frame::Ping;
        let s = serde_json::to_string(&ping).unwrap();
        let back: Frame = serde_json::from_str(&s).unwrap();
        assert!(matches!(back, Frame::Ping));

        let pong = Frame::Pong;
        let s2 = serde_json::to_string(&pong).unwrap();
        let back2: Frame = serde_json::from_str(&s2).unwrap();
        assert!(matches!(back2, Frame::Pong));
    }
}
