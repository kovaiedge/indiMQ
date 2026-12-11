use std::{fmt, io};

/// Everything that can go wrong in the client.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Network or file error.
    Io(io::Error),
    /// The URL could not be understood.
    InvalidUrl(String),
    /// TLS setup failed (bad PEM, unknown server name, ...).
    Tls(String),
    /// Not a valid topic name or filter.
    InvalidTopic(String),
    /// The server broke the protocol or sent something we could not decode.
    Protocol(String),
    /// The server refused the connection (CONNACK reason code).
    ConnectRejected(u8),
    /// The server refused a publish, subscribe or unsubscribe (reason code).
    Rejected(u8),
    /// The offline queue is full.
    QueueFull,
    /// Not connected, and the offline queue is turned off.
    NotConnected,
    /// The client was shut down (all handles dropped or `disconnect` called).
    Closed,
    /// No answer in time.
    Timeout,
    /// The feature needs MQTT 5, a cargo feature, or server support.
    Unsupported(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "i/o error: {e}"),
            Error::InvalidUrl(u) => write!(f, "invalid url: {u}"),
            Error::Tls(e) => write!(f, "tls: {e}"),
            Error::InvalidTopic(t) => write!(f, "invalid topic '{t}'"),
            Error::Protocol(e) => write!(f, "protocol error: {e}"),
            Error::ConnectRejected(c) => write!(f, "connection refused by server (reason 0x{c:02X})"),
            Error::Rejected(c) => write!(f, "refused by server (reason 0x{c:02X})"),
            Error::QueueFull => f.write_str("offline queue is full"),
            Error::NotConnected => f.write_str("not connected"),
            Error::Closed => f.write_str("client is closed"),
            Error::Timeout => f.write_str("timed out"),
            Error::Unsupported(what) => write!(f, "not supported: {what}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}

impl From<indimq_codec::Error> for Error {
    fn from(e: indimq_codec::Error) -> Self {
        Error::Protocol(e.to_string())
    }
}

/// Result alias for this crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;
