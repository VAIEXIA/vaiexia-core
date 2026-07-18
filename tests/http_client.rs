#![cfg(all(feature = "http", feature = "server-http"))]
use std::sync::Arc;
use vaiexia_core::auth::{Capability, ScopeSet, Subject, SubjectId, Verifier};
use vaiexia_core::protocol::{Method, Outcome};
use vaiexia_core::server::{serve, Service};
use vaiexia_core::transport::impls::http::HttpTransport;
use vaiexia_core::transport::Requester;
use vaiexia_core::protocol::{Request, RequestId};
use vaiexia_core::version::ProtoVersion;

struct AllowAll;
impl Verifier for AllowAll {
    fn verify(&self, _c: Option<&Capability>, _m: &Method) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject { id: SubjectId::new("t"), scopes: ScopeSet::from_iter(["server.read"]) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn http_transport_calls_a_real_server() {
    let svc = Arc::new(Service::builder().verifier(AllowAll)
        .method(Method::new("server.ping").unwrap(), |_p,_s| async { Ok(serde_json::json!("pong")) }).build());
    let handle = serve(svc, "127.0.0.1:0").await.unwrap();

    let t = HttpTransport::new(format!("http://{}", handle.addr()));
    let req = Request { id: RequestId::new(), version: ProtoVersion::CURRENT,
        method: Method::new("server.ping").unwrap(), params: serde_json::Value::Null, capability: None };
    let resp = t.request(req).await.unwrap();
    assert!(matches!(resp.outcome, Outcome::Ok(v) if v == serde_json::json!("pong")));

    handle.shutdown();
}
