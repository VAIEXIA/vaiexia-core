//! P0.4 — TLS integration tests.
//!
//! Requires `--features server-tls`.  The test generates a self-signed cert
//! in-process with `rcgen`, spins up `serve_tls`, makes an HTTPS request and
//! asserts 200 OK.

#![cfg(feature = "server-tls")]

use rcgen::{generate_simple_self_signed, CertifiedKey};
use reqwest::Client;
use std::sync::{Arc, OnceLock};
use rustls as _; // ensure ring provider is linked in dev builds
use vaiexia_core::auth::{Capability, ScopeSet, Subject, SubjectId, Verifier};
use vaiexia_core::protocol::Method;
use vaiexia_core::server::{serve_tls, Service, TlsServerConfig};

/// Install the ring crypto provider exactly once for the test process.
/// Required because both `aws-lc-rs` and `ring` are in the dep tree and
/// rustls cannot auto-select when multiple providers are present.
fn install_crypto_provider() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

struct AllowAll;
impl Verifier for AllowAll {
    fn verify(
        &self,
        _c: Option<&Capability>,
        _m: &Method,
    ) -> vaiexia_core::error::Result<Subject> {
        Ok(Subject {
            id: SubjectId::new("t"),
            scopes: ScopeSet::from_iter(["tls.read"]),
        })
    }
}

/// Generate a self-signed certificate valid for `localhost` / `127.0.0.1`.
fn self_signed_cert() -> (Vec<u8>, Vec<u8>) {
    let subject_alt_names = vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
    ];
    let CertifiedKey { cert, signing_key } =
        generate_simple_self_signed(subject_alt_names).expect("generate self-signed cert");
    let cert_pem = cert.pem().into_bytes();
    let key_pem = signing_key.serialize_pem().into_bytes();
    (cert_pem, key_pem)
}

/// Build a `reqwest::Client` that trusts `cert_pem` (DER bytes of the
/// self-signed cert's PEM form).
fn client_trusting(cert_pem: &[u8]) -> Client {
    let cert = reqwest::Certificate::from_pem(cert_pem).expect("parse cert pem");
    Client::builder()
        .add_root_certificate(cert)
        .build()
        .expect("client build")
}

// ── Tests ────────────────────────────────────────────────────────────────────

/// serve_tls binds, /health returns 200, /hello returns server hello.
#[tokio::test(flavor = "multi_thread")]
async fn tls_health_endpoint_returns_200() {
    install_crypto_provider();
    let svc = Arc::new(Service::builder().verifier(AllowAll).build());
    let (cert_pem, key_pem) = self_signed_cert();
    let tls_cfg = TlsServerConfig {
        cert_pem: cert_pem.clone(),
        key_pem,
        client_ca_pem: None,
    };

    let handle = serve_tls(svc, "127.0.0.1:0", tls_cfg)
        .await
        .expect("serve_tls bind");
    let addr = handle.addr();
    let client = client_trusting(&cert_pem);

    let resp = client
        .get(format!("https://{addr}/health"))
        .send()
        .await
        .expect("https GET /health");
    assert_eq!(resp.status().as_u16(), 200);

    handle.shutdown();
}

/// serve_tls /hello returns a valid ServerHello JSON payload.
#[tokio::test(flavor = "multi_thread")]
async fn tls_hello_endpoint_returns_server_hello() {
    install_crypto_provider();
    use vaiexia_core::protocol::ServerHello;

    let svc = Arc::new(Service::builder().verifier(AllowAll).build());
    let (cert_pem, key_pem) = self_signed_cert();
    let tls_cfg = TlsServerConfig {
        cert_pem: cert_pem.clone(),
        key_pem,
        client_ca_pem: None,
    };

    let handle = serve_tls(svc, "127.0.0.1:0", tls_cfg)
        .await
        .expect("serve_tls bind");
    let addr = handle.addr();
    let client = client_trusting(&cert_pem);

    let hello: ServerHello = client
        .get(format!("https://{addr}/hello"))
        .send()
        .await
        .expect("https GET /hello")
        .json()
        .await
        .expect("parse ServerHello");
    assert!(!hello.features.is_empty());

    handle.shutdown();
}

/// TlsClientConfig is a plain config type — no I/O, just verify it's usable.
#[test]
fn tls_client_config_is_constructible() {
    use vaiexia_core::transport::tls::TlsClientConfig;

    let cfg = TlsClientConfig {
        extra_roots_pem: None,
        pinned_spki_sha256: None,
    };
    // Just verify Clone + Debug compile and don't panic.
    let cloned = cfg.clone();
    let _ = format!("{cloned:?}");
}
