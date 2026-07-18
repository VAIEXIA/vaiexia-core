use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// A lightweight, wasm-safe cancellation signal.
///
/// Backed by an `Arc<AtomicBool>` so it is `Clone + Send + Sync` on native
/// and cheaply copyable on wasm (where `Send` is not required).
///
/// On native targets (with `tokio` available), `cancelled()` is also
/// awaitable via an internal `tokio::sync::Notify`.
#[cfg(all(
    not(target_arch = "wasm32"),
    any(feature = "http", feature = "ws", feature = "server-http")
))]
#[derive(Clone, Debug)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
    notify: Arc<tokio::sync::Notify>,
}

/// Wasm or no-tokio-features variant — poll-only (no async `cancelled()` future).
#[cfg(not(all(
    not(target_arch = "wasm32"),
    any(feature = "http", feature = "ws", feature = "server-http")
)))]
#[derive(Clone, Debug)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
}

// ── Default impls ──────────────────────────────────────────────────────────

#[cfg(all(
    not(target_arch = "wasm32"),
    any(feature = "http", feature = "ws", feature = "server-http")
))]
impl Default for CancellationToken {
    fn default() -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

#[cfg(not(all(
    not(target_arch = "wasm32"),
    any(feature = "http", feature = "ws", feature = "server-http")
)))]
impl Default for CancellationToken {
    fn default() -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }
}

// ── Shared methods ─────────────────────────────────────────────────────────

impl CancellationToken {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if `cancel()` has been called.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

// ── Tokio-enabled methods ──────────────────────────────────────────────────

#[cfg(all(
    not(target_arch = "wasm32"),
    any(feature = "http", feature = "ws", feature = "server-http")
))]
impl CancellationToken {
    /// Signal cancellation. Any pending `cancelled()` futures will resolve.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Async future that resolves once `cancel()` is called.
    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        self.notify.notified().await;
    }
}

// ── Fallback methods (no tokio) ────────────────────────────────────────────

#[cfg(not(all(
    not(target_arch = "wasm32"),
    any(feature = "http", feature = "ws", feature = "server-http")
)))]
impl CancellationToken {
    /// Signal cancellation.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_token_is_not_cancelled() {
        let t = CancellationToken::new();
        assert!(!t.is_cancelled());
    }

    #[test]
    fn cancel_sets_flag() {
        let t = CancellationToken::new();
        t.cancel();
        assert!(t.is_cancelled());
    }

    #[test]
    fn clone_shares_state() {
        let t = CancellationToken::new();
        let t2 = t.clone();
        t.cancel();
        assert!(t2.is_cancelled());
    }

    #[cfg(all(
        not(target_arch = "wasm32"),
        any(feature = "http", feature = "ws", feature = "server-http")
    ))]
    #[tokio::test]
    async fn cancelled_future_resolves_after_cancel() {
        let t = CancellationToken::new();
        let t2 = t.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            t2.cancel();
        });
        t.cancelled().await;
        assert!(t.is_cancelled());
    }
}
