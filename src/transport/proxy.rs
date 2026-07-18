//! Proxy configuration types.
//!
//! This module is always compiled (no feature gate) — it is pure configuration
//! data: serialisable structs and enums with no I/O.  Platform-specific proxy
//! *dialling* (speaking SOCKS5/CONNECT) is a later concern.

use serde::{Deserialize, Serialize};
use std::fmt;

// ── ProxyKind ────────────────────────────────────────────────────────────────

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyKind {
    Socks5,
    HttpConnect,
}

// ── ProxyAuth ────────────────────────────────────────────────────────────────

/// Credentials for a proxy hop.
///
/// The `Debug` implementation **redacts** `pass` — the password never appears
/// in log output.
#[derive(Clone, Serialize, Deserialize)]
pub struct ProxyAuth {
    pub user: String,
    pub pass: String,
}

impl fmt::Debug for ProxyAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyAuth")
            .field("user", &self.user)
            .field("pass", &"<redacted>")
            .finish()
    }
}

// ── ProxyHop ─────────────────────────────────────────────────────────────────

/// A single hop in a proxy chain.
///
/// `Debug` delegates to the struct's fields; because `ProxyAuth`'s `Debug`
/// redacts the password the chain redaction is transitive.
#[derive(Clone, Serialize, Deserialize)]
pub struct ProxyHop {
    pub kind: ProxyKind,
    pub addr: String,
    pub auth: Option<ProxyAuth>,
}

impl fmt::Debug for ProxyHop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyHop")
            .field("kind", &self.kind)
            .field("addr", &self.addr)
            .field("auth", &self.auth)
            .finish()
    }
}

// ── ProxyConfig ───────────────────────────────────────────────────────────────

/// Top-level proxy configuration.
///
/// `chain` allows expressing multi-hop proxies (e.g. SOCKS5 → HTTP-CONNECT).
/// `Debug` redacts all passwords transitively via `ProxyAuth`'s custom impl.
#[derive(Clone, Serialize, Deserialize)]
pub struct ProxyConfig {
    pub kind: ProxyKind,
    pub addr: String,
    pub auth: Option<ProxyAuth>,
    #[serde(default)]
    pub chain: Vec<ProxyHop>,
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyConfig")
            .field("kind", &self.kind)
            .field("addr", &self.addr)
            .field("auth", &self.auth)
            .field("chain", &self.chain)
            .finish()
    }
}
