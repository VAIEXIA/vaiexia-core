use crate::auth::Capability;
use crate::error::Result;

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait Credentials: crate::transport::MaybeSend + crate::transport::MaybeSync {
    async fn capability(&self) -> Result<Capability>;
}

pub struct StaticCredentials(pub Capability);

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl Credentials for StaticCredentials {
    async fn capability(&self) -> Result<Capability> {
        Ok(self.0.clone())
    }
}
