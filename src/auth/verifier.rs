use crate::auth::{Capability, Subject};
use crate::error::Result;
use crate::protocol::{Method, Topic};

pub trait Verifier: Send + Sync {
    fn verify(&self, capability: Option<&Capability>, method: &Method) -> Result<Subject>;

    /// Verify that the capability is allowed to subscribe to `topic`.
    ///
    /// Default: delegates to [`verify`][Self::verify] against a synthesised
    /// `<base>.subscribe` method (e.g. `server.subscribe` for topic
    /// `server.logs`). Existing `Verifier` implementations keep compiling
    /// unchanged and inherit this behaviour automatically.
    fn verify_topic(
        &self,
        capability: Option<&Capability>,
        topic: &Topic,
    ) -> Result<Subject> {
        self.verify(capability, &topic.to_subscribe_method())
    }
}
