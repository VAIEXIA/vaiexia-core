use crate::auth::Capability;
use crate::diagnostic::Diagnostic;
use crate::protocol::{Method, RequestId};
use crate::version::ProtoVersion;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    pub id: RequestId,
    pub version: ProtoVersion,
    pub method: Method,
    #[serde(default)]
    pub params: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<Capability>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Outcome {
    Ok(serde_json::Value),
    Err(Diagnostic),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Response {
    pub id: RequestId,
    pub server_version: ProtoVersion,
    pub outcome: Outcome,
    #[serde(default)]
    pub diagnostics: Vec<Diagnostic>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostic::{codes, Diagnostic};
    use crate::protocol::{Method, RequestId};
    use crate::version::ProtoVersion;

    #[test]
    fn request_roundtrips_json() {
        let req = Request {
            id: RequestId::new(),
            version: ProtoVersion::CURRENT,
            method: Method::new("server.services.list").unwrap(),
            params: serde_json::json!({"filter":"running"}),
            capability: None,
        };
        let s = serde_json::to_string(&req).unwrap();
        let back: Request = serde_json::from_str(&s).unwrap();
        assert_eq!(back.method.as_str(), "server.services.list");
    }
    #[test]
    fn response_carries_diagnostics_with_ok_outcome() {
        let resp = Response {
            id: RequestId::new(),
            server_version: ProtoVersion::CURRENT,
            outcome: Outcome::Ok(serde_json::json!([])),
            diagnostics: vec![Diagnostic::warn(codes::API_VERSION_OUTDATED, "upgrade")],
        };
        let s = serde_json::to_string(&resp).unwrap();
        let back: Response = serde_json::from_str(&s).unwrap();
        assert_eq!(back.diagnostics.len(), 1);
        assert!(matches!(back.outcome, Outcome::Ok(_)));
    }
    #[test]
    fn response_tolerates_unknown_future_fields() {
        let json = r#"{"id":"x","server_version":{"major":1,"minor":0},"outcome":{"ok":[]},"future_field":true}"#;
        let back: Response = serde_json::from_str(json).unwrap();
        assert!(back.diagnostics.is_empty());
    }
}
