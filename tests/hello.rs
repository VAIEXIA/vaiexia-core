#![cfg(all(feature = "http", feature = "server-http"))]

use std::sync::Arc;
use vaiexia_core::auth::{Capability, ScopeSet, Subject, SubjectId, Verifier};
use vaiexia_core::protocol::{Method, ServerHello};
use vaiexia_core::server::{serve, Service};
use vaiexia_core::transport::impls::http::HttpTransport;
use vaiexia_core::version::ProtoVersion;

struct AllowAll;
impl Verifier for AllowAll {
    fn verify(&self, _c: Option<&Capability>, _m: &Method) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject { id: SubjectId::new("t"), scopes: ScopeSet::from_iter(["server.read"]) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn hello_endpoint_returns_version_and_features() {
    let svc = Arc::new(Service::builder().verifier(AllowAll).build());
    let handle = serve(svc, "127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", handle.addr());

    let transport = HttpTransport::new(&base);
    let hello: ServerHello = transport.hello().await.unwrap();

    assert_eq!(hello.server_version, ProtoVersion::CURRENT);
    assert!(
        !hello.features.is_empty(),
        "server should advertise at least one feature"
    );
    assert!(
        hello.features.iter().any(|f| f == "typed-events"),
        "expected typed-events in features, got {:?}", hello.features
    );
    assert!(
        hello.features.iter().any(|f| f == "cancellation"),
        "expected cancellation in features, got {:?}", hello.features
    );

    handle.shutdown();
}
