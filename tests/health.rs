#![cfg(all(feature = "http", feature = "server-http"))]

use std::sync::Arc;
use vaiexia_core::auth::{Capability, ScopeSet, Subject, SubjectId, Verifier};
use vaiexia_core::protocol::Method;
use vaiexia_core::server::{serve, Service};
use vaiexia_core::transport::impls::http::HttpTransport;

struct AllowAll;
impl Verifier for AllowAll {
    fn verify(&self, _c: Option<&Capability>, _m: &Method) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject { id: SubjectId::new("t"), scopes: ScopeSet::from_iter(["server.read"]) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn health_endpoint_returns_ok() {
    let svc = Arc::new(Service::builder().verifier(AllowAll).build());
    let handle = serve(svc, "127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", handle.addr());

    let transport = HttpTransport::new(&base);
    assert!(
        transport.health().await.unwrap(),
        "expected health() to return true for a running server"
    );

    handle.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn health_builder_timeout_works() {
    use std::time::Duration;

    let svc = Arc::new(Service::builder().verifier(AllowAll).build());
    let handle = serve(svc, "127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", handle.addr());

    // Builder with a generous timeout should still succeed
    let transport = HttpTransport::builder()
        .base(&base)
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    assert!(transport.health().await.unwrap());

    handle.shutdown();
}
