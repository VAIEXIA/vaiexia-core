//! Client-side TLS configuration types.
//!
//! This module is always compiled (no feature gate) — it is pure configuration
//! data.  Deep wiring into reqwest / tungstenite TLS (custom roots, SPKI
//! pinning) is a follow-up milestone.

/// Client TLS configuration (config-only; no I/O).
///
/// # Future use
/// - `extra_roots_pem`: custom CA bundle to trust in addition to the system
///   roots — useful for private / self-signed server certificates.
/// - `pinned_spki_sha256`: reject any server whose leaf certificate's
///   SubjectPublicKeyInfo SHA-256 digest does not match this value (HPKP-style
///   pinning).  Deep wiring into reqwest / tungstenite is a follow-up.
#[derive(Clone, Debug)]
pub struct TlsClientConfig {
    /// Optional extra PEM-encoded root certificate bundle to trust.
    pub extra_roots_pem: Option<Vec<u8>>,
    /// Optional SPKI pin: 32-byte SHA-256 of the leaf cert's
    /// SubjectPublicKeyInfo.  `None` means no pinning.
    pub pinned_spki_sha256: Option<[u8; 32]>,
}
