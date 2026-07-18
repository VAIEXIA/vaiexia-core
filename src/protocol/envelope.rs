use crate::auth::Capability;
use crate::diagnostic::{Diagnostic, Severity};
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

impl Outcome {
    /// Returns `true` if this is an `Ok` variant.
    pub fn is_ok(&self) -> bool {
        matches!(self, Outcome::Ok(_))
    }

    /// Returns the inner value if this is `Ok`, otherwise `None`.
    pub fn value(&self) -> Option<&serde_json::Value> {
        match self {
            Outcome::Ok(v) => Some(v),
            Outcome::Err(_) => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Response {
    pub id: RequestId,
    pub server_version: ProtoVersion,
    pub outcome: Outcome,
    #[serde(default)]
    pub diagnostics: Vec<Diagnostic>,
}

impl Response {
    /// Returns `true` if the outcome is `Ok`.
    pub fn is_ok(&self) -> bool {
        self.outcome.is_ok()
    }

    /// Returns the inner `Ok` value, or `None` if the outcome is `Err`.
    pub fn value(&self) -> Option<&serde_json::Value> {
        self.outcome.value()
    }

    /// Iterates over diagnostics that are not errors (i.e. warnings and info).
    pub fn warnings(&self) -> impl Iterator<Item = &Diagnostic> {
        self.diagnostics.iter().filter(|d| d.severity != Severity::Error)
    }

    /// Convert this response into a `Result`:
    /// - `Ok(value)` when the outcome is `Ok`
    /// - `Err(diagnostic)` when the outcome is `Err`
    pub fn into_result(self) -> std::result::Result<serde_json::Value, Diagnostic> {
        match self.outcome {
            Outcome::Ok(v) => Ok(v),
            Outcome::Err(d) => Err(d),
        }
    }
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

    // ── Outcome ergonomics ────────────────────────────────────────────────────

    #[test]
    fn outcome_is_ok_true_for_ok_variant() {
        let o = Outcome::Ok(serde_json::json!("hello"));
        assert!(o.is_ok());
    }

    #[test]
    fn outcome_is_ok_false_for_err_variant() {
        let o = Outcome::Err(Diagnostic::error(codes::METHOD_NOT_FOUND, "nope"));
        assert!(!o.is_ok());
    }

    #[test]
    fn outcome_value_returns_inner_on_ok() {
        let o = Outcome::Ok(serde_json::json!(42));
        assert_eq!(o.value(), Some(&serde_json::json!(42)));
    }

    #[test]
    fn outcome_value_returns_none_on_err() {
        let o = Outcome::Err(Diagnostic::error(codes::UNAUTHENTICATED, "denied"));
        assert!(o.value().is_none());
    }

    // ── Response ergonomics ───────────────────────────────────────────────────

    fn ok_resp(value: serde_json::Value) -> Response {
        Response {
            id: RequestId::new(),
            server_version: ProtoVersion::CURRENT,
            outcome: Outcome::Ok(value),
            diagnostics: vec![],
        }
    }

    fn err_resp(d: Diagnostic) -> Response {
        Response {
            id: RequestId::new(),
            server_version: ProtoVersion::CURRENT,
            outcome: Outcome::Err(d),
            diagnostics: vec![],
        }
    }

    #[test]
    fn response_is_ok_true_for_ok_outcome() {
        assert!(ok_resp(serde_json::json!("ok")).is_ok());
    }

    #[test]
    fn response_is_ok_false_for_err_outcome() {
        assert!(!err_resp(Diagnostic::error(codes::UNAUTHENTICATED, "no")).is_ok());
    }

    #[test]
    fn response_value_returns_inner_on_ok() {
        let r = ok_resp(serde_json::json!({"x": 1}));
        assert_eq!(r.value(), Some(&serde_json::json!({"x": 1})));
    }

    #[test]
    fn response_value_returns_none_on_err() {
        let r = err_resp(Diagnostic::error(codes::METHOD_NOT_FOUND, "no"));
        assert!(r.value().is_none());
    }

    #[test]
    fn response_warnings_excludes_errors() {
        let r = Response {
            id: RequestId::new(),
            server_version: ProtoVersion::CURRENT,
            outcome: Outcome::Ok(serde_json::json!(null)),
            diagnostics: vec![
                Diagnostic::warn(codes::API_VERSION_OUTDATED, "update soon"),
                Diagnostic::error(codes::UNAUTHENTICATED, "denied"),
                Diagnostic::info(codes::RATE_LIMIT_SOON, "slow down"),
            ],
        };
        let warnings: Vec<_> = r.warnings().collect();
        assert_eq!(warnings.len(), 2, "should exclude the error diagnostic");
        assert!(warnings.iter().all(|d| d.severity != crate::diagnostic::Severity::Error));
    }

    #[test]
    fn response_into_result_ok() {
        let r = ok_resp(serde_json::json!("value"));
        assert_eq!(r.into_result().unwrap(), serde_json::json!("value"));
    }

    #[test]
    fn response_into_result_err() {
        let d = Diagnostic::error(codes::METHOD_NOT_FOUND, "gone");
        let r = err_resp(d.clone());
        let err = r.into_result().unwrap_err();
        assert_eq!(err.code, d.code);
    }
}
