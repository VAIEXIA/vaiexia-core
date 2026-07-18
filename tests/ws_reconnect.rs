#![cfg(all(feature = "ws", feature = "server-http"))]
use std::sync::Arc;
use std::time::Duration;
use futures_util::StreamExt;
use vaiexia_core::auth::{Capability, ScopeSet, Subject, SubjectId, Verifier};
use vaiexia_core::protocol::{Event, Method, Seq, Topic};
use vaiexia_core::server::{serve, Service};
use vaiexia_core::transport::impls::ws::WsTransport;
use vaiexia_core::transport::{ConnectionState, Connection, Subscriber};

struct AllowAll;
impl Verifier for AllowAll {
    fn verify(&self, _c: Option<&Capability>, _m: &Method) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject { id: SubjectId::new("t"), scopes: ScopeSet::from_iter(["server.read"]) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn resubscribes_after_a_server_restart() {
    let topic = Topic::new("server.logs");
    // server #1
    let mut b1 = Service::builder().verifier(AllowAll);
    let src1 = b1.event_source_sender(topic.clone());
    let svc1 = Arc::new(b1.build());
    let h1 = serve(svc1, "127.0.0.1:0").await.unwrap();
    let addr = h1.addr();

    let t = WsTransport::connect(format!("ws://{addr}/ws")).await.unwrap();
    let mut stream = t.subscribe(&topic).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    src1.send(Event { topic: topic.clone(), seq: Seq(1), payload: serde_json::json!("before") }).unwrap();
    let a = tokio::time::timeout(Duration::from_secs(2), stream.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(a.payload, serde_json::json!("before"));

    // kill server #1, bring up server #2 on the SAME addr
    h1.shutdown();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut b2 = Service::builder().verifier(AllowAll);
    let src2 = b2.event_source_sender(topic.clone());
    let svc2 = Arc::new(b2.build());
    let h2 = serve(svc2, &addr.to_string()).await.unwrap();

    // the transport should reconnect + resubscribe within the backoff window
    tokio::time::sleep(Duration::from_secs(1)).await;
    src2.send(Event { topic: topic.clone(), seq: Seq(2), payload: serde_json::json!("after") }).unwrap();
    let b = tokio::time::timeout(Duration::from_secs(5), stream.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(b.payload, serde_json::json!("after"));

    h2.shutdown();
    // verify transport knows it's connected
    assert_eq!(t.state(), ConnectionState::Connected);
}
