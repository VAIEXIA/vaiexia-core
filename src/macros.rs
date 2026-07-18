//! Convenience macros for constructing validated [`Method`] and [`Topic`] values
//! from string literals at compile time.
//!
//! # Panics
//!
//! Both macros panic if the literal does not satisfy the format rules enforced
//! by [`Method::new`] or the plain [`Topic::new`] constructor.  Because the
//! argument must be a string literal, the panic occurs at program startup (for
//! constants in `const` positions) or at the first call-site execution, making
//! it easy to catch in development.
//!
//! [`Method`]: crate::protocol::Method
//! [`Topic`]: crate::protocol::Topic

/// Construct a [`Method`] from a string literal, panicking on an invalid name.
///
/// ```rust
/// use vaiexia_core::method;
/// let m = method!("server.ping");
/// assert_eq!(m.as_str(), "server.ping");
/// ```
///
/// [`Method`]: crate::protocol::Method
#[macro_export]
macro_rules! method {
    ($s:literal) => {
        $crate::protocol::Method::new($s).expect(concat!("invalid method literal: ", $s))
    };
}

/// Construct a [`Topic`] from a string literal.
///
/// ```rust
/// use vaiexia_core::topic;
/// let t = topic!("metrics.cpu");
/// assert_eq!(t.as_str(), "metrics.cpu");
/// ```
///
/// [`Topic`]: crate::protocol::Topic
#[macro_export]
macro_rules! topic {
    ($s:literal) => {
        $crate::protocol::Topic::new($s)
    };
}

#[cfg(test)]
mod tests {
    #[test]
    fn method_macro_produces_valid_method() {
        let m = method!("server.ping");
        assert_eq!(m.as_str(), "server.ping");
    }

    #[test]
    fn method_macro_three_segment() {
        let m = method!("vpn.peers.create");
        assert_eq!(m.as_str(), "vpn.peers.create");
    }

    #[test]
    #[should_panic(expected = "invalid method literal")]
    fn method_macro_panics_on_invalid() {
        let _ = method!("single");
    }

    #[test]
    fn topic_macro_produces_valid_topic() {
        let t = topic!("metrics.cpu");
        assert_eq!(t.as_str(), "metrics.cpu");
    }

    #[test]
    fn topic_macro_any_string_is_accepted() {
        let t = topic!("server.logs.errors");
        assert_eq!(t.as_str(), "server.logs.errors");
    }
}
