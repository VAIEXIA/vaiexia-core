//! vaiexia-core — the VAIEXIA ecosystem interaction contract and transport toolkit.
//!
//! Layers: L0 foundation (protocol, version, diagnostic, error, auth) — pure and
//! wasm-safe; L1 transport (abstraction + mock); L2 endpoints (client, server).

#[macro_use]
mod macros;

pub mod auth;
pub mod client;
pub mod diagnostic;
pub mod error;
pub mod protocol;
pub mod server;
pub mod transport;
pub mod version;

/// Common imports for consumers.
pub mod prelude {
    pub use crate::auth::{
        Capability, Credentials, Scope, ScopeSet, StaticCredentials, Subject, SubjectId, Verifier,
    };
    pub use crate::client::{
        CallOptions, CancellationToken, Client, ClientBuilder, Interceptor, MetricsSink,
    };
    pub use crate::diagnostic::{codes, Diagnostic, Severity};
    pub use crate::error::{CoreError, Result};
    pub use crate::protocol::{Captures, Event, Method, Outcome, Request, RequestId, Response, Seq, ServerHello, Topic, TopicPattern};
    pub use crate::server::Service;
    pub use crate::transport::proxy::{ProxyAuth, ProxyConfig, ProxyKind};
    pub use crate::transport::{ConnectionState, EventStream, Requester, Subscriber, Transport, TypedEventStream};
    pub use crate::version::{compatibility, Compatibility, ProtoVersion};
}
