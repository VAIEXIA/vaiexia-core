#![cfg(all(feature = "ws", feature = "server-http"))]
use std::sync::Arc;
use std::time::Duration;
use futures_util::StreamExt;
use vaiexia_core::auth::{Capability, ScopeSet, Subject, SubjectId, Verifier};
use vaiexia_core::protocol::{Event, Method, Seq, Topic};
use vaiexia_core::server::{serve, Service};
use vaiexia_core::transport::impls::ws::WsTransport;
use vaiexia_core::transport::Subscriber;

struct AllowAll;
impl Verifier for AllowAll {
    fn verify(&self, _c: Option<&Capability>, _m: &Method) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject { id: SubjectId::new("t"), scopes: ScopeSet::from_iter(["server.read"]) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ws_transport_receives_streamed_events() {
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
