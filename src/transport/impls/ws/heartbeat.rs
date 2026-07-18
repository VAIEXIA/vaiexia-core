//! Heartbeat integration for `WsTransport`.
//!
//! The heartbeat is baked into the pump loop in `reconnect.rs` via `tokio::select!`
//! with a periodic `tokio::time::interval`. This module exports the constants and
//! a helper used by the pump so the values are easy to tune and test.
//!
//! Design:
//! - Every `PING_INTERVAL` the supervisor sends a `Frame::Ping` over the socket.
//! - If no inbound traffic (any frame, not just Pong) arrives within `LIVENESS_WINDOW`
//!   after a Ping, the supervisor treats the socket as dead and drops it to force a
//!   reconnect.
//!
//! The server already echoes `Frame::Ping` → `Frame::Pong`, so normal operation
//! keeps the liveness timer reset. On a silent dead socket the window expires first.

use std::time::{Duration, Instant};

/// How often to send a `Frame::Ping` when the socket is idle.
pub(super) const PING_INTERVAL: Duration = Duration::from_secs(10);

/// How long to wait after a Ping for any inbound traffic before declaring the
/// socket dead. Must be longer than a typical round-trip; shorter than
/// `PING_INTERVAL` so we don't accumulate pending pings.
pub(super) const LIVENESS_WINDOW: Duration = Duration::from_secs(5);

/// Tracker that drives liveness decisions in the pump loop.
pub(super) struct Liveness {
    /// When we last sent a Ping (or `None` if no Ping is pending).
    ping_sent_at: Option<Instant>,
}

impl Liveness {
    pub(super) fn new() -> Self {
        Self { ping_sent_at: None }
    }

    /// Call when any inbound traffic arrives; resets the liveness window.
    pub(super) fn record_inbound(&mut self) {
        self.ping_sent_at = None;
    }

    /// Call just after sending a `Frame::Ping`.
    pub(super) fn record_ping_sent(&mut self) {
        self.ping_sent_at.get_or_insert_with(Instant::now);
    }

    /// Returns `true` when the liveness window has expired and the socket should
    /// be dropped to trigger a reconnect.
    pub(super) fn is_dead(&self) -> bool {
        self.ping_sent_at
            .map(|t| t.elapsed() >= LIVENESS_WINDOW)
            .unwrap_or(false)
    }
}
