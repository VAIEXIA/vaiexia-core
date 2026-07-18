//! `ServerHello` — the JSON body returned by `GET /hello`.
//!
//! Lets clients confirm server version and discover advertised feature flags
//! before issuing RPC calls.

use crate::version::ProtoVersion;
use serde::{Deserialize, Serialize};

/// Response from `GET /hello`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServerHello {
    /// The protocol version this server speaks.
    pub server_version: ProtoVersion,
    /// Optional capability strings this build advertises.
    ///
    /// Examples: `["typed-events", "cancellation", "topic-filter"]`.
    /// Clients may use this to negotiate features without a full RPC round-trip.
    pub features: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::version::ProtoVersion;

    #[test]
    fn roundtrips_through_json() {
        let hello = ServerHello {
            server_version: ProtoVersion::CURRENT,
            features: vec!["typed-events".into(), "cancellation".into()],
        };
        let s = serde_json::to_string(&hello).unwrap();
        let back: ServerHello = serde_json::from_str(&s).unwrap();
        assert_eq!(back, hello);
    }

    #[test]
    fn empty_features_roundtrips() {
        let hello = ServerHello {
            server_version: ProtoVersion::CURRENT,
            features: vec![],
        };
        let s = serde_json::to_string(&hello).unwrap();
        let back: ServerHello = serde_json::from_str(&s).unwrap();
        assert_eq!(back.features.len(), 0);
    }
}
