/// P0.1 — ProxyConfig: serde round-trip + Debug redaction tests.
///
/// These types are always compiled (no feature gate) so this file has no
/// `#![cfg(feature = "...")]` guard.

use vaiexia_core::transport::proxy::{ProxyAuth, ProxyConfig, ProxyHop, ProxyKind};

// ── serde round-trip ─────────────────────────────────────────────────────────

#[test]
fn proxy_config_socks5_round_trip() {
    let cfg = ProxyConfig {
        kind: ProxyKind::Socks5,
        addr: "127.0.0.1:1080".to_owned(),
        auth: None,
        chain: vec![],
    };
    let json = serde_json::to_string(&cfg).unwrap();
    let back: ProxyConfig = serde_json::from_str(&json).unwrap();
    assert_eq!(back.kind, cfg.kind);
    assert_eq!(back.addr, cfg.addr);
    assert!(back.auth.is_none());
    assert!(back.chain.is_empty());
}

#[test]
fn proxy_config_http_connect_with_auth_round_trip() {
    let cfg = ProxyConfig {
        kind: ProxyKind::HttpConnect,
        addr: "proxy.example.com:8080".to_owned(),
        auth: Some(ProxyAuth {
            user: "alice".to_owned(),
            pass: "s3cr3t".to_owned(),
        }),
        chain: vec![],
    };
    let json = serde_json::to_string(&cfg).unwrap();
    let back: ProxyConfig = serde_json::from_str(&json).unwrap();
    assert_eq!(back.kind, ProxyKind::HttpConnect);
    assert_eq!(back.addr, "proxy.example.com:8080");
    let auth = back.auth.unwrap();
    assert_eq!(auth.user, "alice");
    assert_eq!(auth.pass, "s3cr3t");
}

#[test]
fn proxy_config_chain_round_trip() {
    let cfg = ProxyConfig {
        kind: ProxyKind::Socks5,
        addr: "10.0.0.1:1080".to_owned(),
        auth: None,
        chain: vec![ProxyHop {
            kind: ProxyKind::HttpConnect,
            addr: "10.0.0.2:8080".to_owned(),
            auth: Some(ProxyAuth { user: "bob".to_owned(), pass: "pw".to_owned() }),
        }],
    };
    let json = serde_json::to_string(&cfg).unwrap();
    let back: ProxyConfig = serde_json::from_str(&json).unwrap();
    assert_eq!(back.chain.len(), 1);
    assert_eq!(back.chain[0].addr, "10.0.0.2:8080");
}

// ── Debug redaction ───────────────────────────────────────────────────────────

#[test]
fn proxy_auth_debug_redacts_password() {
    let auth = ProxyAuth {
        user: "alice".to_owned(),
        pass: "supersecret".to_owned(),
    };
    let debug = format!("{auth:?}");
    // Must contain the username but MUST NOT contain the actual password.
    assert!(debug.contains("alice"), "username should appear in Debug: {debug}");
    assert!(
        !debug.contains("supersecret"),
        "password must be redacted in Debug: {debug}"
    );
}

#[test]
fn proxy_config_debug_redacts_password() {
    let cfg = ProxyConfig {
        kind: ProxyKind::Socks5,
        addr: "127.0.0.1:1080".to_owned(),
        auth: Some(ProxyAuth {
            user: "user".to_owned(),
            pass: "topsecret".to_owned(),
        }),
        chain: vec![],
    };
    let debug = format!("{cfg:?}");
    assert!(
        !debug.contains("topsecret"),
        "password must be redacted in ProxyConfig Debug: {debug}"
    );
}

#[test]
fn proxy_hop_debug_redacts_password() {
    let hop = ProxyHop {
        kind: ProxyKind::HttpConnect,
        addr: "10.0.0.1:8080".to_owned(),
        auth: Some(ProxyAuth {
            user: "u".to_owned(),
            pass: "hidden_pw".to_owned(),
        }),
    };
    let debug = format!("{hop:?}");
    assert!(
        !debug.contains("hidden_pw"),
        "password must be redacted in ProxyHop Debug: {debug}"
    );
}
