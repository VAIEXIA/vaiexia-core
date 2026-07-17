use serde::{Deserialize, Serialize};

/// Protocol version (semver-ish: compatibility is decided by `major`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtoVersion {
    pub major: u16,
    pub minor: u16,
}

impl ProtoVersion {
    pub const fn new(major: u16, minor: u16) -> Self {
        Self { major, minor }
    }
    /// The version this build of core speaks.
    pub const CURRENT: ProtoVersion = ProtoVersion::new(1, 0);
}
