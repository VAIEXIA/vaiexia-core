mod retry;
mod state;
mod stream;

pub use retry::{BackoffPolicy, Idempotency};
pub use state::ConnectionState;
pub use stream::EventStream;

use crate::error::Result;
use crate::protocol::{Request, Response, Topic};
use async_trait::async_trait;

/// Unary request/response. (ISP: a client that never subscribes needs only this.)
#[async_trait]
pub trait Requester: Send + Sync {
    async fn request(&self, req: Request) -> Result<Response>;
}

/// Server→client event subscription.
#[async_trait]
pub trait Subscriber: Send + Sync {
    async fn subscribe(&self, topic: &Topic) -> Result<EventStream>;
}

/// Live connection status.
pub trait Connection: Send + Sync {
    fn state(&self) -> ConnectionState;
}

/// Convenience supertrait for transports that do all three.
pub trait Transport: Requester + Subscriber + Connection {}
impl<T: Requester + Subscriber + Connection> Transport for T {}

#[cfg(any(test, feature = "mock"))]
pub mod mock;

#[cfg(any(feature = "ws", feature = "server-http"))]
pub mod frame;

#[cfg(any(feature = "http", feature = "ws"))]
pub mod impls;
