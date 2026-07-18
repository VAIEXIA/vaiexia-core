use crate::client::cancel::CancellationToken;
use std::time::Duration;

/// Options that apply to a single `Client::call_with` invocation.
#[derive(Debug, Default, Clone)]
pub struct CallOptions {
    /// Optional wall-clock deadline for the request.
    pub timeout: Option<Duration>,
    /// Optional cancellation signal. If already cancelled when `call_with` is
    /// invoked the call returns `CoreError::Cancelled` immediately.
    pub cancel: Option<CancellationToken>,
}

impl CallOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeout(mut self, d: Duration) -> Self {
        self.timeout = Some(d);
        self
    }

    pub fn with_cancel(mut self, t: CancellationToken) -> Self {
        self.cancel = Some(t);
        self
    }
}
