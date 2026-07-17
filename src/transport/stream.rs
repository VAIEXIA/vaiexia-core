use crate::error::Result;
use crate::protocol::Event;
use futures::stream::Stream;
use std::pin::Pin;

/// A stream of events for a subscription. Items are `Result` so mid-stream
/// transport failures surface without ending the type.
pub type EventStream = Pin<Box<dyn Stream<Item = Result<Event>> + Send>>;
