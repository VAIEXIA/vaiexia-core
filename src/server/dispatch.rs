use crate::auth::Verifier;
use crate::diagnostic::{codes, Diagnostic};
use crate::protocol::{Outcome, Request, Response};
use crate::server::registry::Registry;
use crate::version::{compatibility, Compatibility, ProtoVersion};
use std::sync::Arc;

#[cfg(any(feature = "server-http", feature = "ws"))]
use crate::server::registry::events::EventRegistry;

/// A transport-agnostic request handler built from registered methods.
pub struct Service {
    pub(crate) registry: Registry,
    pub(crate) verifier: Arc<dyn Verifier>,
    #[cfg(any(feature = "server-http", feature = "ws"))]
    pub(crate) events: std::sync::Arc<std::sync::Mutex<EventRegistry>>,
}

impl Service {
    pub fn builder() -> crate::server::builder::ServiceBuilder {
        crate::server::builder::ServiceBuilder::new()
    }

    #[cfg(any(feature = "server-http", feature = "ws"))]
    pub fn event_source(&self, topic: &crate::protocol::Topic) -> Option<crate::server::registry::events::EventSource> {
        self.events.lock().unwrap().get(topic)
    }

    /// Check whether the given capability is allowed to subscribe to `topic`.
    ///
    /// Delegates to [`Verifier::verify_topic`][crate::auth::Verifier::verify_topic].
    pub fn verify_topic(
        &self,
        capability: Option<&crate::auth::Capability>,
        topic: &crate::protocol::Topic,
    ) -> crate::error::Result<crate::auth::Subject> {
        self.verifier.verify_topic(capability, topic)
    }

    /// Handle a request using this build's CURRENT server version.
    pub async fn handle(&self, req: Request) -> Response {
        self.handle_with_server_version(req, ProtoVersion::CURRENT).await
    }

    /// Handle a request, negotiating against an explicit server version (for tests).
    pub async fn handle_with_server_version(&self, req: Request, server_version: ProtoVersion) -> Response {
        let mut diagnostics = Vec::new();
        // 1. version negotiation
        match compatibility(req.version, server_version) {
            Compatibility::Unsupported => {
                return Response {
                    id: req.id,
                    server_version,
                    outcome: Outcome::Err(Diagnostic::error(codes::API_VERSION_UNSUPPORTED, "protocol version unsupported")),
                    diagnostics,
                };
            }
            Compatibility::OlderButCompatible => {
                diagnostics.push(Diagnostic::warn(codes::API_VERSION_OUTDATED, "a newer API version is available"));
            }
            Compatibility::Ok => {}
        }
        // 2. auth
        let subject = match self.verifier.verify(req.capability.as_ref(), &req.method) {
            Ok(s) => s,
            Err(_) => {
                return Response {
                    id: req.id,
                    server_version,
                    outcome: Outcome::Err(Diagnostic::error(codes::UNAUTHENTICATED, "authentication failed")),
                    diagnostics,
                };
            }
        };
        // 3. route
        let Some(handler) = self.registry.get(&req.method) else {
            return Response {
                id: req.id,
                server_version,
                outcome: Outcome::Err(Diagnostic::error(codes::METHOD_NOT_FOUND, format!("no method {}", req.method))),
                diagnostics,
            };
        };
        // 4. run
        let outcome = match handler(req.params, subject).await {
            Ok(v) => Outcome::Ok(v),
            Err(d) => Outcome::Err(d),
        };
        Response { id: req.id, server_version, outcome, diagnostics }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{Capability, ScopeSet, Subject, SubjectId, Verifier};
    use crate::diagnostic::{codes, Severity};
    use crate::protocol::{Method, Outcome, Request, RequestId};
    use crate::version::ProtoVersion;

    struct AllowAll;
    impl Verifier for AllowAll {
        fn verify(&self, _cap: Option<&Capability>, _m: &Method) -> crate::error::Result<Subject> {
            Ok(Subject { id: SubjectId::new("tester"), scopes: ScopeSet::from_iter(["server.read"]) })
        }
    }

    fn req(method: &str, version: ProtoVersion) -> Request {
        Request { id: RequestId::new(), version, method: Method::new(method).unwrap(),
                  params: serde_json::Value::Null, capability: None }
    }

    #[tokio::test]
    async fn dispatches_to_a_registered_handler() {
        let svc = Service::builder()
            .verifier(AllowAll)
            .method(Method::new("server.ping").unwrap(), |_p, _s| async { Ok(serde_json::json!("pong")) })
            .build();
        let resp = svc.handle(req("server.ping", ProtoVersion::CURRENT)).await;
        assert!(matches!(resp.outcome, Outcome::Ok(v) if v == serde_json::json!("pong")));
    }

    #[tokio::test]
    async fn unknown_method_is_a_non_fatal_route_error_diagnostic() {
        let svc = Service::builder().verifier(AllowAll).build();
        let resp = svc.handle(req("server.nope", ProtoVersion::CURRENT)).await;
        match resp.outcome { Outcome::Err(d) => assert_eq!(d.code, codes::METHOD_NOT_FOUND), _ => panic!("expected err") }
    }

    #[tokio::test]
    async fn older_client_gets_a_version_warning_but_is_served() {
        let svc = Service::builder()
            .verifier(AllowAll)
            .method(Method::new("server.ping").unwrap(), |_p, _s| async { Ok(serde_json::json!("pong")) })
            .build();
        // server CURRENT is 1.0; simulate an older client 1.0 vs server 1.0 == Ok; use a server ahead:
        let resp = svc.handle_with_server_version(req("server.ping", ProtoVersion::new(1, 0)), ProtoVersion::new(1, 2)).await;
        assert!(matches!(resp.outcome, Outcome::Ok(_)));
        assert!(resp.diagnostics.iter().any(|d| d.code == codes::API_VERSION_OUTDATED && d.severity == Severity::Warning));
    }
}
