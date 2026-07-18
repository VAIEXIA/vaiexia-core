use crate::auth::{Subject, Verifier};
use crate::diagnostic::{codes, Diagnostic};
use crate::protocol::Method;
use crate::server::registry::{HandlerResult, Registry};
use crate::server::Service;
use std::future::Future;
use std::sync::Arc;

pub struct ServiceBuilder {
    registry: Registry,
    verifier: Option<Arc<dyn Verifier>>,
    #[cfg(any(feature = "server-http", feature = "ws"))]
    events: crate::server::registry::events::EventRegistry,
}

impl ServiceBuilder {
    pub fn new() -> Self {
        Self {
            registry: Registry::default(),
            verifier: None,
            #[cfg(any(feature = "server-http", feature = "ws"))]
            events: Default::default(),
        }
    }
    pub fn verifier<V: Verifier + 'static>(mut self, v: V) -> Self {
        self.verifier = Some(Arc::new(v));
        self
    }
    pub fn method<F, Fut>(mut self, method: Method, f: F) -> Self
    where
        F: Fn(serde_json::Value, Subject) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.registry.insert(method, f);
        self
    }

    /// Register a typed method handler.
    ///
    /// `P` is the parameter type (deserialized from the request's `params` JSON);
    /// `R` is the return type (serialized to JSON on success).
    ///
    /// Deserialization errors produce an `INVALID_PARAMS` diagnostic; serialization
    /// errors on the response produce an `INTERNAL` diagnostic (this should not happen
    /// for well-formed `R`).
    pub fn method_typed<P, R, F, Fut>(self, method: Method, f: F) -> Self
    where
        P: serde::de::DeserializeOwned + 'static,
        R: serde::Serialize + 'static,
        F: Fn(P, Subject) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<R, Diagnostic>> + Send + 'static,
    {
        let f = Arc::new(f);
        self.method(method, move |params, subject| {
            let f = Arc::clone(&f);
            async move {
                let typed: P = match serde_json::from_value(params) {
                    Ok(p) => p,
                    Err(e) => {
                        return Err(Diagnostic::error(
                            codes::INVALID_PARAMS,
                            format!("invalid params: {e}"),
                        ));
                    }
                };
                let result = f(typed, subject).await?;
                serde_json::to_value(result).map_err(|e| {
                    Diagnostic::error(codes::INTERNAL, format!("serialization error: {e}"))
                })
            }
        })
    }

    #[cfg(any(feature = "server-http", feature = "ws"))]
    pub fn event_source_sender(&mut self, topic: crate::protocol::Topic) -> tokio::sync::broadcast::Sender<crate::protocol::Event> {
        self.events.source(topic)
    }

    pub fn build(self) -> Service {
        Service {
            registry: self.registry,
            verifier: self.verifier.expect("Service requires a verifier"),
            #[cfg(any(feature = "server-http", feature = "ws"))]
            events: std::sync::Arc::new(std::sync::Mutex::new(self.events)),
        }
    }
}

impl Default for ServiceBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{Capability, ScopeSet, SubjectId, Verifier};
    use crate::diagnostic::codes;
    use crate::protocol::{Method, Outcome, Request, RequestId};
    use crate::version::ProtoVersion;
    use serde::{Deserialize, Serialize};

    struct AllowAll;
    impl Verifier for AllowAll {
        fn verify(&self, _cap: Option<&Capability>, _m: &Method) -> crate::error::Result<Subject> {
            Ok(Subject { id: SubjectId::new("tester"), scopes: ScopeSet::from_iter(["server.read"]) })
        }
    }

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct EchoParams { msg: String }

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct EchoReply { echoed: String }

    #[tokio::test]
    async fn method_typed_round_trips_struct() {
        let svc = ServiceBuilder::new()
            .verifier(AllowAll)
            .method_typed(
                Method::new("echo.message").unwrap(),
                |p: EchoParams, _subject| async move {
                    Ok(EchoReply { echoed: p.msg })
                },
            )
            .build();

        let req = Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: Method::new("echo.message").unwrap(),
            params: serde_json::json!({ "msg": "hello" }),
            capability: None,
        };
        let resp = svc.handle(req).await;
        let val = match resp.outcome {
            Outcome::Ok(v) => v,
            Outcome::Err(d) => panic!("expected Ok, got Err: {d}"),
        };
        let reply: EchoReply = serde_json::from_value(val).unwrap();
        assert_eq!(reply.echoed, "hello");
    }

    #[tokio::test]
    async fn method_typed_invalid_params_returns_invalid_params_code() {
        let svc = ServiceBuilder::new()
            .verifier(AllowAll)
            .method_typed(
                Method::new("echo.message").unwrap(),
                |p: EchoParams, _subject| async move {
                    Ok(EchoReply { echoed: p.msg })
                },
            )
            .build();

        let req = Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: Method::new("echo.message").unwrap(),
            params: serde_json::json!("not an object"), // wrong shape
            capability: None,
        };
        let resp = svc.handle(req).await;
        match resp.outcome {
            Outcome::Err(d) => assert_eq!(d.code, codes::INVALID_PARAMS),
            Outcome::Ok(_) => panic!("expected Err for invalid params"),
        }
    }
}
