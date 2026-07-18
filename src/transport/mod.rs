mod retry;
mod state;
mod stream;

pub use retry::{BackoffPolicy, Idempotency};
pub use state::ConnectionState;
pub use stream::EventStream;

use crate::error::Result;
use crate::protocol::{Request, Response, Topic};

// ── Target-aware Send/Sync helpers ──────────────────────────────────────────

/// On native targets, `MaybeSend` is equivalent to `Send`.
/// On wasm32, it's a no-op blanket trait (futures are `!Send`).
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSend: Send {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send> MaybeSend for T {}
#[cfg(target_arch = "wasm32")]
pub trait MaybeSend {}
#[cfg(target_arch = "wasm32")]
impl<T> MaybeSend for T {}

/// On native targets, `MaybeSync` is equivalent to `Sync`.
/// On wasm32, it's a no-op blanket trait.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSync: Sync {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Sync> MaybeSync for T {}
#[cfg(target_arch = "wasm32")]
pub trait MaybeSync {}
#[cfg(target_arch = "wasm32")]
impl<T> MaybeSync for T {}

// ── Transport traits ─────────────────────────────────────────────────────────

/// Unary request/response. (ISP: a client that never subscribes needs only this.)
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait Requester: MaybeSend + MaybeSync {
    async fn request(&self, req: Request) -> Result<Response>;
}

/// Server→client event subscription.
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait Subscriber: MaybeSend + MaybeSync {
    async fn subscribe(&self, topic: &Topic) -> Result<EventStream>;
}

/// Live connection status.
pub trait Connection: MaybeSend + MaybeSync {
    fn state(&self) -> ConnectionState;
}

/// Convenience supertrait for transports that do all three.
pub trait Transport: Requester + Subscriber + Connection {}
impl<T: Requester + Subscriber + Connection> Transport for T {}

#[cfg(any(test, feature = "mock"))]
pub mod mock;

#[cfg(any(feature = "ws", feature = "server-http", feature = "wasm"))]
pub mod frame;

#[cfg(any(feature = "http", feature = "ws", feature = "wasm"))]
pub mod impls;

/// Sequence-dedup stream adapter (used by WS transports; unit-tested directly).
#[cfg(any(test, feature = "ws", feature = "wasm"))]
pub mod dedup;
