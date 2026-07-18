//! Shared state for the supervised WebSocket connection loop.
//!
//! The actual supervise loop lives in `super` (`mod.rs`) as `run_supervised` /
//! `pump`, keeping borrow-checker lifetimes simple. This module owns the `Shared`
//! struct that is threaded between `WsTransport` and the background task.

use crate::protocol::{Event, Topic};
use crate::transport::{BackoffPolicy, ConnectionState};
use std::collections::HashSet;
use std::sync::Mutex;
use tokio::sync::broadcast;

/// State shared between `WsTransport` and the supervise task.
pub(super) struct Shared {
    /// The WebSocket URL to (re-)connect to.
    pub url: String,
    /// Topics that must be re-subscribed after every reconnect.
    pub active: Mutex<HashSet<Topic>>,
    /// Current connection state (Connected / Reconnecting{attempt}).
    pub state: Mutex<ConnectionState>,
    /// Broadcast channel: all inbound `Frame::Event` messages are forwarded here.
    pub events: broadcast::Sender<Event>,
    /// Reconnection backoff policy.
    pub backoff: BackoffPolicy,
}
