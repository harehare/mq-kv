//! Where another server is reached.

use std::fmt;

/// The host and port of a server. Written as `host:port`, where an IPv6 host is
/// in brackets.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Address {
    /// A name or an IP address, without brackets.
    pub host: String,
    /// The port clients use.
    pub port: u16,
}

impl Address {
    /// The server at `port` of `host`.
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        let host = host.into();
        Self { host, port }
    }

    /// Reads `host:port`.
    pub fn parse(text: &str) -> Option<Self> {
        let (host, port) = text.rsplit_once(':')?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let port = port.parse().ok()?;
        (!host.is_empty()).then(|| Self::new(host, port))
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Self { host, port } = self;

        match host.contains(':') {
            true => write!(f, "[{host}]:{port}"),
            false => write!(f, "{host}:{port}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Address;

    #[test]
    fn reads_what_it_writes() {
        for text in ["10.0.0.1:6380", "db.example:1", "[::1]:6380"] {
            let address = Address::parse(text).unwrap();
            assert_eq!(address.to_string(), text);
        }

        assert_eq!(
            Address::parse("[::1]:6380"),
            Some(Address::new("::1", 6380))
        );

        for text in ["", "host", ":6380", "host:", "host:65536"] {
            assert_eq!(Address::parse(text), None, "{text}");
        }
    }
}
