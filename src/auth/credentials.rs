use crate::auth::Capability;
use crate::error::Result;
use async_trait::async_trait;

#[async_trait]
pub trait Credentials: Send + Sync {
    async fn capability(&self) -> Result<Capability>;
}

pub struct StaticCredentials(pub Capability);

#[async_trait]
impl Credentials for StaticCredentials {
    async fn capability(&self) -> Result<Capability> {
        Ok(self.0.clone())
    }
}
