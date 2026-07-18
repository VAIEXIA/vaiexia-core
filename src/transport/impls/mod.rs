#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
pub mod http;
#[cfg(all(feature = "wasm", target_arch = "wasm32"))]
#[path = "http_wasm.rs"]
pub mod http;
#[cfg(all(feature = "ws", not(target_arch = "wasm32")))]
pub mod ws;
#[cfg(all(feature = "wasm", target_arch = "wasm32"))]
#[path = "ws_wasm.rs"]
pub mod ws;
