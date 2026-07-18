pub mod builder;
mod dispatch;
pub mod registry;

pub use builder::ServiceBuilder;
pub use dispatch::Service;

#[cfg(feature = "server-http")]
mod http;
#[cfg(feature = "server-http")]
pub use http::{serve, ServeHandle};
