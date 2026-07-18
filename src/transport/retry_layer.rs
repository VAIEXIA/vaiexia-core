//! Retry wrapper that retries idempotent transient failures with backoff.
//!
//! Wrap any [`Requester`] (plus optionally [`Subscriber`] / [`Connection`]) to
//! get automatic retry on `Timeout`, `Disconnected`, and `Transport` errors.
//! All other errors (`Serialize`, `NoRoute`, `Auth`, `Remote`) are returned
//! immediately without retrying.
//!
//! Available when any transport feature is enabled (`http`, `ws`, or `wasm`).

use crate::error::{CoreError, Result};
use crate::protocol::{Request, Response, Topic};
use crate::transport::{BackoffPolicy, Connection, ConnectionState, EventStream, Requester, Subscriber};

/// Wraps an inner transport and retries idempotent transient errors.
pub struct Retrying<T> {
    pub(crate) inner: T,
    pub(crate) policy: BackoffPolicy,
    pub(crate) max_attempts: u32,
}

impl<T> Retrying<T> {
    /// Create a new `Retrying` wrapper.
    ///
    /// * `inner`        — the underlying transport.
    /// * `policy`       — backoff delay schedule.
    /// * `max_attempts` — maximum total attempts (1 = no retries, 2 = one retry, …).
    pub fn new(inner: T, policy: BackoffPolicy, max_attempts: u32) -> Self {
        Self { inner, policy, max_attempts }
    }

    /// Returns `true` for errors that justify a retry.
    fn is_transient(err: &CoreError) -> bool {
        matches!(err, CoreError::Timeout | CoreError::Disconnected | CoreError::Transport(_))
    }
}

// ── Requester ────────────────────────────────────────────────────────────────

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl<T: Requester> Requester for Retrying<T> {
    async fn request(&self, req: Request) -> Result<Response> {
        let attempts = self.max_attempts.max(1);
        let mut last_err: CoreError = CoreError::Transport("no attempts made".into());

        for attempt in 0..attempts {
            match self.inner.request(req.clone()).await {
                Ok(resp) => return Ok(resp),
                Err(e) if Self::is_transient(&e) => {
                    last_err = e;
                    if attempt + 1 < attempts {
                        #[cfg(not(target_arch = "wasm32"))]
                        tokio::time::sleep(self.policy.delay(attempt)).await;
                        #[cfg(target_arch = "wasm32")]
                        gloo_timers::future::sleep(self.policy.delay(attempt)).await;
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err)
    }
}

// ── Subscriber ───────────────────────────────────────────────────────────────

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl<T: Subscriber> Subscriber for Retrying<T> {
    async fn subscribe(&self, topic: &Topic) -> Result<EventStream> {
        self.inner.subscribe(topic).await
    }
}

// ── Connection ───────────────────────────────────────────────────────────────

impl<T: Connection> Connection for Retrying<T> {
    fn state(&self) -> ConnectionState {
        self.inner.state()
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::CoreError;
    use crate::protocol::{Method, Outcome, RequestId, Response};
    use crate::transport::BackoffPolicy;
    use crate::version::ProtoVersion;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    /// A minimal requester that fails `fail_count` times then succeeds.
    struct FailN {
        fail_count: u32,
        call_count: Arc<AtomicU32>,
    }

    impl FailN {
        fn new(fail_count: u32, call_count: Arc<AtomicU32>) -> Self {
            Self { fail_count, call_count }
        }
    }

    #[async_trait::async_trait]
    impl Requester for FailN {
        async fn request(&self, req: Request) -> Result<Response> {
            let n = self.call_count.fetch_add(1, Ordering::SeqCst);
            if n < self.fail_count {
                Err(CoreError::Disconnected)
            } else {
                Ok(Response {
                    id: req.id,
                    server_version: ProtoVersion::CURRENT,
                    outcome: Outcome::Ok(serde_json::json!("ok")),
                    diagnostics: vec![],
                })
            }
        }
    }

    impl Connection for FailN {
        fn state(&self) -> ConnectionState {
            ConnectionState::Connected
        }
    }

    fn fast_policy() -> BackoffPolicy {
        BackoffPolicy {
            base: Duration::from_millis(1),
            factor: 1.0,
            max: Duration::from_millis(1),
            jitter: false,
        }
    }

    fn req() -> Request {
        Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: Method::new("test.ping").unwrap(),
            params: serde_json::Value::Null,
            capability: None,
        }
    }

    #[tokio::test]
    async fn succeeds_after_transient_failures() {
        let calls = Arc::new(AtomicU32::new(0));
        let inner = FailN::new(2, calls.clone()); // fail twice, succeed on 3rd
        let retrying = Retrying::new(inner, fast_policy(), 5);

        let result = retrying.request(req()).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 3, "expected 3 total calls");
    }

    #[tokio::test]
    async fn fails_when_all_attempts_exhausted() {
        let calls = Arc::new(AtomicU32::new(0));
        let inner = FailN::new(10, calls.clone()); // will always fail within 3 attempts
        let retrying = Retrying::new(inner, fast_policy(), 3);

        let result = retrying.request(req()).await;
        assert!(matches!(result, Err(CoreError::Disconnected)));
        assert_eq!(calls.load(Ordering::SeqCst), 3, "expected exactly 3 attempts");
    }

    #[tokio::test]
    async fn immediate_success_needs_one_call() {
        let calls = Arc::new(AtomicU32::new(0));
        let inner = FailN::new(0, calls.clone()); // always succeeds
        let retrying = Retrying::new(inner, fast_policy(), 3);

        let result = retrying.request(req()).await;
        assert!(result.is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// Non-transient errors (e.g. Serialize) are NOT retried.
    struct AlwaysSerializeError;

    #[async_trait::async_trait]
    impl Requester for AlwaysSerializeError {
        async fn request(&self, _req: Request) -> Result<Response> {
            Err(CoreError::Serialize("bad json".into()))
        }
    }

    impl Connection for AlwaysSerializeError {
        fn state(&self) -> ConnectionState {
            ConnectionState::Connected
        }
    }

    #[tokio::test]
    async fn non_transient_error_not_retried() {
        // We use a wrapper that counts calls via a shared counter
        let calls = Arc::new(AtomicU32::new(0));

        struct CountedSerialize { calls: Arc<AtomicU32> }

        #[async_trait::async_trait]
        impl Requester for CountedSerialize {
            async fn request(&self, _req: Request) -> Result<Response> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Err(CoreError::Serialize("bad".into()))
            }
        }

        impl Connection for CountedSerialize {
            fn state(&self) -> ConnectionState { ConnectionState::Connected }
        }

        let inner = CountedSerialize { calls: calls.clone() };
        let retrying = Retrying::new(inner, fast_policy(), 5);

        let result = retrying.request(req()).await;
        assert!(matches!(result, Err(CoreError::Serialize(_))));
        // Should only call once — no retries for non-transient error
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
