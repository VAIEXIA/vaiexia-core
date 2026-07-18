//! `MetricsSink` — optional hook for observing request outcomes and connection state.

use crate::transport::{ConnectionState, MaybeSend, MaybeSync};
use std::time::Duration;

use crate::protocol::Method;

/// Receives observability events from the client.
///
/// All methods have no-op defaults so implementations only override what they need.
pub trait MetricsSink: MaybeSend + MaybeSync {
    /// Called after each `call_with` completes (success or error).
    ///
    /// - `ok` — whether the request succeeded without a transport/timeout/cancel error
    /// - `latency` — wall-clock time from request dispatch to response received
    ///   (native: measured with `std::time::Instant`; wasm: `Duration::ZERO`)
    fn on_request(&self, method: &Method, ok: bool, latency: Duration) {
        let _ = (method, ok, latency);
    }

    /// Called when the transport's connection state changes.
    fn on_connection(&self, state: ConnectionState) {
        let _ = state;
    }
}

/// A `MetricsSink` that discards all events (the default).
pub struct NoopSink;

impl MetricsSink for NoopSink {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::sync::Arc;

    pub struct CountingSink {
        pub calls: AtomicU32,
        pub last_ok: AtomicBool,
    }

    impl CountingSink {
        pub fn new() -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicU32::new(0),
                last_ok: AtomicBool::new(false),
            })
        }
    }

    impl MetricsSink for CountingSink {
        fn on_request(&self, _method: &Method, ok: bool, _latency: Duration) {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.last_ok.store(ok, Ordering::Relaxed);
        }
    }

    #[test]
    fn noop_sink_compiles_and_does_nothing() {
        let sink = NoopSink;
        sink.on_request(
            &crate::protocol::Method::new("test.method").unwrap(),
            true,
            Duration::from_millis(10),
        );
        sink.on_connection(ConnectionState::Connected);
    }
}
