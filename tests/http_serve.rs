#![cfg(feature = "server-http")]
use std::sync::Arc;
use vaiexia_core::auth::{Capability, ScopeSet, Subject, SubjectId, Verifier};
use vaiexia_core::protocol::{Method, Outcome, Request, RequestId, Response};
use vaiexia_core::server::{serve, Service};
use vaiexia_core::version::ProtoVersion;

struct AllowAll;
impl Verifier for AllowAll {
    fn verify(&self, _c: Option<&Capability>, _m: &Method) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject { id: SubjectId::new("t"), scopes: ScopeSet::from_iter(["server.read"]) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn http_rpc_dispatches_to_service() {
    let svc = Arc::new(
        Service::builder()
            .verifier(AllowAll)
            .method(Method::new("server.ping").unwrap(), |_p, _s| async {
                Ok(serde_json::json!("pong"))
            })
            .build(),
    );
    // serve() binds and returns the bound addr + a shutdown handle
    let handle = serve(svc, "127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/rpc", handle.addr());

    let req = Request {
        id: RequestId::new(),
        version: ProtoVersion::CURRENT,
        method: Method::new("server.ping").unwrap(),
        params: serde_json::Value::Null,
        capability: None,
    };
    let resp: Response = reqwest::Client::new()
        .post(&url)
        .json(&req)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(matches!(resp.outcome, Outcome::Ok(v) if v == serde_json::json!("pong")));

    handle.shutdown();
}
