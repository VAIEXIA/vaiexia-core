//! vaiexia-core — the VAIEXIA ecosystem interaction contract and transport toolkit.
//!
//! Layers: L0 foundation (protocol, version, diagnostic, error, auth) — pure and
//! wasm-safe; L1 transport (abstraction + mock); L2 endpoints (client, server).

pub mod auth;
pub mod client;
pub mod diagnostic;
pub mod error;
pub mod protocol;
pub mod server;
pub mod transport;
pub mod version;
