use crate::version::ProtoVersion;

/// Verdict of comparing a client version against a server version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compatibility {
    Ok,
    OlderButCompatible,
    Unsupported,
}

/// Decide compatibility of a `client` version talking to a `server`.
pub fn compatibility(client: ProtoVersion, server: ProtoVersion) -> Compatibility {
    if client.major != server.major {
        Compatibility::Unsupported
    } else if client.minor < server.minor {
        Compatibility::OlderButCompatible
    } else {
        Compatibility::Ok
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::version::ProtoVersion;

    #[test]
    fn same_version_is_ok() {
        assert_eq!(compatibility(ProtoVersion::new(1, 2), ProtoVersion::new(1, 2)), Compatibility::Ok);
    }
    #[test]
    fn older_minor_client_is_compatible() {
        assert_eq!(compatibility(ProtoVersion::new(1, 1), ProtoVersion::new(1, 3)), Compatibility::OlderButCompatible);
    }
    #[test]
    fn newer_minor_client_is_ok() {
        assert_eq!(compatibility(ProtoVersion::new(1, 5), ProtoVersion::new(1, 3)), Compatibility::Ok);
    }
    #[test]
    fn different_major_is_unsupported() {
        assert_eq!(compatibility(ProtoVersion::new(2, 0), ProtoVersion::new(1, 3)), Compatibility::Unsupported);
    }
}
