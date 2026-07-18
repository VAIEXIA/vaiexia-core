pub mod builder;
mod dispatch;
pub mod registry;

pub use builder::ServiceBuilder;
pub use dispatch::Service;

#[cfg(feature = "server-http")]
mod http;
#[cfg(feature = "server-http")]
pub use http::{serve, ServeHandle};

#[cfg(feature = "server-tls")]
mod tls;
#[cfg(feature = "server-tls")]
pub use tls::{serve_tls, TlsServeHandle, TlsServerConfig};
