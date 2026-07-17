#![cfg(feature = "mock")]

use std::sync::Arc;
use vaiexia_core::auth::{Capability, ScopeSet, StaticCredentials, Subject, SubjectId, Verifier};
use vaiexia_core::client::Client;
use vaiexia_core::diagnostic::codes;
use vaiexia_core::error::CoreError;
use vaiexia_core::protocol::{Method, Outcome};
use vaiexia_core::server::Service;
use vaiexia_core::transport::mock::MockTransport;
use vaiexia_core::version::ProtoVersion;

struct AllowAll;
impl Verifier for AllowAll {
    fn verify(
        &self,
        _c: Option<&Capability>,
        _m: &Method,
    ) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject {
            id: SubjectId::new("t"),
            scopes: ScopeSet::from_iter(["server.read"]),
        })
    }
}

#[tokio::test]
async fn client_reaches_service_through_mock_transport() {
    // Wire a Service behind the mock: each mock request is dispatched by the Service.
    let svc = Arc::new(
        Service::builder()
            .verifier(AllowAll)
            .method(
                Method::new("server.ping").unwrap(),
                |_p, _s| async { Ok(serde_json::json!("pong")) },
            )
            .build(),
    );
    let mock = MockTransport::new();
    let svc2 = svc.clone();
    mock.on_request(move |r| {
        let svc3 = svc2.clone();
        let req = r.clone();
        let resp = futures::executor::block_on(async move { svc3.handle(req).await });
        Ok(resp)
    });

    let client = Client::builder()
        .credentials(StaticCredentials(Capability::new("tok")))
        .connect(mock);

    let resp = client
        .call(
            Method::new("server.ping").unwrap(),
            serde_json::Value::Null,
        )
        .await
        .unwrap();
    assert!(matches!(resp.outcome, Outcome::Ok(ref v) if *v == serde_json::json!("pong")));
}

#[tokio::test]
async fn disconnect_surfaces_as_core_error() {
    let mock = MockTransport::new();
    mock.fail_next(CoreError::Disconnected);
    let client = Client::builder().connect(mock);
    let err = client
        .call(
            Method::new("server.ping").unwrap(),
            serde_json::Value::Null,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Disconnected));
}

#[tokio::test]
async fn version_outdated_warning_rides_along_ok() {
    let svc = Arc::new(
        Service::builder()
            .verifier(AllowAll)
            .method(
                Method::new("server.ping").unwrap(),
                |_p, _s| async { Ok(serde_json::json!("pong")) },
            )
            .build(),
    );
    let mock = MockTransport::new();
    let svc2 = svc.clone();
    mock.on_request(move |r| {
        let s = svc2.clone();
        let req = r.clone();
        Ok(futures::executor::block_on(async move {
            s.handle_with_server_version(req, ProtoVersion::new(1, 2))
                .await
        }))
    });
    let client = Client::builder().connect(mock);
    let resp = client
        .call(
            Method::new("server.ping").unwrap(),
            serde_json::Value::Null,
        )
        .await
        .unwrap();
    assert!(matches!(resp.outcome, Outcome::Ok(_)));
    assert!(resp
        .diagnostics
        .iter()
        .any(|d| d.code == codes::API_VERSION_OUTDATED));
}
