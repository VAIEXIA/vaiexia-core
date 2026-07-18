#![cfg(all(feature = "ws", feature = "server-http"))]

use std::sync::Arc;
use std::time::Duration;
use futures_util::StreamExt;
use vaiexia_core::auth::{Capability, ScopeSet, Subject, SubjectId, Verifier};
use vaiexia_core::protocol::{Event, Method, Seq, Topic};
use vaiexia_core::server::{serve, Service};
use vaiexia_core::transport::frame::Frame;
use vaiexia_core::transport::impls::ws::WsTransport;
use vaiexia_core::transport::Subscriber;

// ── Verifiers ─────────────────────────────────────────────────────────────────

/// Allows all method calls but denies topic subscriptions explicitly.
struct DenyTopic;
impl Verifier for DenyTopic {
    fn verify(&self, _c: Option<&Capability>, _m: &Method) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject { id: SubjectId::new("t"), scopes: ScopeSet::from_iter(["server.read"]) })
    }
    fn verify_topic(
        &self,
        _cap: Option<&Capability>,
        _topic: &Topic,
    ) -> vaiexia_core::error::Result<Subject> {
        Err(vaiexia_core::error::CoreError::Auth(
            vaiexia_core::diagnostic::Diagnostic::error(
                vaiexia_core::diagnostic::codes::FORBIDDEN,
                "subscription denied by test verifier",
            ),
        ))
    }
}

/// Allows everything including topic subscriptions.
struct AllowAll;
impl Verifier for AllowAll {
    fn verify(&self, _c: Option<&Capability>, _m: &Method) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject { id: SubjectId::new("t"), scopes: ScopeSet::from_iter(["server.read"]) })
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// A verifier that denies the topic → subscribe results in no events
/// and the client observes a `SubscribeError` frame.
#[tokio::test(flavor = "multi_thread")]
async fn denied_topic_sends_subscribe_error_and_no_events() {
    let topic = Topic::new("server.logs");
    let mut builder = Service::builder().verifier(DenyTopic);
    let source = builder.event_source_sender(topic.clone());
    let svc = Arc::new(builder.build());
    let handle = serve(svc, "127.0.0.1:0").await.unwrap();

    // Use a raw WS connection so we can observe the raw frames.
    use tokio_tungstenite::tungstenite::Message;
    use futures_util::{SinkExt, StreamExt};
    let (mut ws, _) = tokio_tungstenite::connect_async(
        format!("ws://{}/ws", handle.addr())
    ).await.unwrap();

    // Send a Subscribe frame.
    let subscribe_frame = Frame::Subscribe { topic: topic.clone(), filter: None };
    let txt = serde_json::to_string(&subscribe_frame).unwrap();
    ws.send(Message::Text(txt.into())).await.unwrap();

    // Give server time to process and reply.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Emit an event — it must NOT reach us since subscription was denied.
    let _ = source.send(Event { topic: topic.clone(), seq: Seq(1), payload: serde_json::json!("secret") });

    // Give time for any events to propagate (they shouldn't).
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Try to read the next frame with a short timeout — expect SubscribeError.
    let got_frame = tokio::time::timeout(Duration::from_millis(500), ws.next()).await;
    match got_frame {
        Ok(Some(Ok(Message::Text(txt)))) => {
            let frame: Frame = serde_json::from_str(txt.as_str()).unwrap();
            assert!(
                matches!(frame, Frame::SubscribeError { .. }),
                "expected SubscribeError, got: {:?}", frame
            );
        }
        Ok(None) | Err(_) => {
            // Either no message or timeout — but we MUST get a SubscribeError
            panic!("expected SubscribeError frame within timeout");
        }
        Ok(Some(Ok(_))) => panic!("expected Text frame"),
        Ok(Some(Err(e))) => panic!("ws error: {e}"),
    }

    handle.shutdown();
}

/// An allowing verifier → events still flow (existing behavior preserved).
#[tokio::test(flavor = "multi_thread")]
async fn allowed_topic_events_flow() {
    let topic = Topic::new("server.logs");
    let mut builder = Service::builder().verifier(AllowAll);
    let source = builder.event_source_sender(topic.clone());
    let svc = Arc::new(builder.build());
    let handle = serve(svc, "127.0.0.1:0").await.unwrap();

    let t = WsTransport::connect(format!("ws://{}/ws", handle.addr())).await.unwrap();
    let mut stream = t.subscribe(&topic).await.unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    source.send(Event { topic: topic.clone(), seq: Seq(1), payload: serde_json::json!("hello") }).unwrap();

    let got = tokio::time::timeout(Duration::from_secs(2), stream.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(got.payload, serde_json::json!("hello"));

    handle.shutdown();
}

/// Default verify_topic delegates to verify: AllowAll verify → allows topics too.
#[tokio::test(flavor = "multi_thread")]
async fn default_verify_topic_delegates_to_verify_for_allow_all() {
    // AllowAll has no verify_topic override so it uses the default, which
    // calls verify() against the synthesized method.  AllowAll.verify() always
    // returns Ok → subscription should succeed and events flow.
    let topic = Topic::new("vpn.peer");
    let mut builder = Service::builder().verifier(AllowAll);
    let source = builder.event_source_sender(topic.clone());
    let svc = Arc::new(builder.build());
    let handle = serve(svc, "127.0.0.1:0").await.unwrap();

    let t = WsTransport::connect(format!("ws://{}/ws", handle.addr())).await.unwrap();
    let mut stream = t.subscribe(&topic).await.unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    source.send(Event { topic: topic.clone(), seq: Seq(1), payload: serde_json::json!(42) }).unwrap();

    let got = tokio::time::timeout(Duration::from_secs(2), stream.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(got.payload, serde_json::json!(42));

    handle.shutdown();
}
