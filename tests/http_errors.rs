#![cfg(all(feature = "http", feature = "server-http"))]

use std::sync::Arc;
use std::time::Duration;
use vaiexia_core::auth::{Capability, ScopeSet, Subject, SubjectId, Verifier};
use vaiexia_core::diagnostic::codes;
use vaiexia_core::error::CoreError;
use vaiexia_core::protocol::{Method, Outcome, Request, RequestId};
use vaiexia_core::server::{serve, Service};
use vaiexia_core::transport::impls::http::HttpTransport;
use vaiexia_core::transport::Requester;
use vaiexia_core::version::ProtoVersion;

struct AllowAll;
impl Verifier for AllowAll {
    fn verify(&self, _c: Option<&Capability>, _m: &Method) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject { id: SubjectId::new("t"), scopes: ScopeSet::from_iter(["server.read"]) })
    }
}

fn dummy_req() -> Request {
    Request {
        id: RequestId::new(),
        version: ProtoVersion::CURRENT,
        method: Method::new("server.ping").unwrap(),
        params: serde_json::Value::Null,
        capability: None,
    }
}

/// Connecting to a port nothing listens on should fail fast with a
/// Transport or Timeout error — not succeed or hang indefinitely.
#[tokio::test(flavor = "multi_thread")]
async fn unreachable_base_returns_transport_error() {
    // Port 1 is reserved and almost certainly not listening.
    let t = HttpTransport::builder()
        .base("http://127.0.0.1:1")
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();

    let result = t.request(dummy_req()).await;
    let err = result.expect_err("expected error for unreachable host");
    assert!(
        matches!(err, CoreError::Transport(_) | CoreError::Timeout),
        "expected Transport or Timeout, got: {err}"
    );
}

/// A raw TCP server that writes a 500 response lets us verify that
/// HttpTransport maps non-2xx HTTP to CoreError::Transport.
#[tokio::test(flavor = "multi_thread")]
async fn non_2xx_response_maps_to_transport_error() {
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    // Spawn a task that accepts one connection and returns HTTP 500.
    tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            // Drain whatever the client sent (we don't need to parse it).
            let mut buf = [0u8; 4096];
            let _ = tokio::time::timeout(
                Duration::from_millis(200),
                stream.readable(),
            )
            .await;
            let _ = stream.try_read(&mut buf);
            // Reply with HTTP 500 Internal Server Error.
            let _ = stream
                .write_all(
                    b"HTTP/1.1 500 Internal Server Error\r\n\
                      Content-Length: 0\r\n\
                      Connection: close\r\n\
                      \r\n",
                )
                .await;
        }
    });

    let t = HttpTransport::new(format!("http://{addr}"));
    let result = t.request(dummy_req()).await;
    let err = result.expect_err("expected error for non-2xx response");
    assert!(
        matches!(err, CoreError::Transport(_)),
        "expected Transport error, got: {err}"
    );
}

/// Sanity check: version negotiation via serve() uses ProtoVersion::CURRENT,
/// so a same-version client gets no spurious API_VERSION_OUTDATED diagnostics.
#[tokio::test(flavor = "multi_thread")]
async fn serve_same_version_client_has_no_version_diagnostic() {
    let svc = Arc::new(
        Service::builder()
            .verifier(AllowAll)
            .method(Method::new("server.ping").unwrap(), |_p, _s| async {
                Ok(serde_json::json!("pong"))
            })
            .build(),
    );
    let handle = serve(svc, "127.0.0.1:0").await.unwrap();
    let t = HttpTransport::new(format!("http://{}", handle.addr()));
    let resp = t.request(dummy_req()).await.unwrap();

    assert!(
        matches!(resp.outcome, Outcome::Ok(_)),
        "expected Ok outcome"
    );
    assert_eq!(
        resp.server_version,
        ProtoVersion::CURRENT,
        "server should advertise CURRENT version"
    );
    assert!(
        !resp.diagnostics.iter().any(|d| d.code == codes::API_VERSION_OUTDATED),
        "same-version client should not receive API_VERSION_OUTDATED"
    );

    handle.shutdown();
}
