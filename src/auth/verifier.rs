use crate::auth::{Capability, Subject};
use crate::error::Result;
use crate::protocol::Method;

pub trait Verifier: Send + Sync {
    fn verify(&self, capability: Option<&Capability>, method: &Method) -> Result<Subject>;
}
