use crate::error::Result;
use crate::protocol::Event;
use futures::stream::Stream;
use std::pin::Pin;

/// A stream of events for a subscription. Items are `Result` so mid-stream
/// transport failures surface without ending the type.
///
/// On native targets the stream must be `Send` (it crosses thread boundaries).
/// On wasm32 the browser is single-threaded so `Send` is not required.
#[cfg(not(target_arch = "wasm32"))]
pub type EventStream = Pin<Box<dyn Stream<Item = Result<Event>> + Send>>;
#[cfg(target_arch = "wasm32")]
pub type EventStream = Pin<Box<dyn Stream<Item = Result<Event>>>>;

/// A typed variant of [`EventStream`] where each item is already deserialized
/// into `E`. Produced by [`Client::subscribe_typed`].
#[cfg(not(target_arch = "wasm32"))]
pub type TypedEventStream<E> = Pin<Box<dyn Stream<Item = Result<E>> + Send>>;
#[cfg(target_arch = "wasm32")]
pub type TypedEventStream<E> = Pin<Box<dyn Stream<Item = Result<E>>>>;
