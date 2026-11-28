use crate::collections::map::store::BoxError;
use thiserror::Error;

/// Errors returned by redissun operations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
    /// The Redis server or the connection reported an error.
    #[error("redis error: {0}")]
    Redis(String),
    /// A value could not be encoded or decoded by the codec.
    #[error("codec error: {0}")]
    Codec(String),
    /// The client configuration is invalid.
    #[error("configuration error: {0}")]
    Config(String),
    /// The lock is not held by the caller, for example because its lease expired.
    #[error("lock is not held by the current owner")]
    LockNotHeld,

    /// The holder of a [`NonReentrantLock`](crate::NonReentrantLock) tried to take it again, Redisson's `IllegalMonitorStateException`.
    #[error("lock {0} is non-reentrant and is already held by this owner")]
    LockReentry(String),

    /// The operation did not complete in time.
    #[error("operation timed out")]
    Timeout,
    /// The operation is not supported by this object.
    #[error("unsupported operation: {0}")]
    Unsupported(String),
    /// A topic subscriber fell behind and missed this many messages.
    #[error("subscriber missed {0} messages")]
    Lagged(usize),
    /// The index is past the end of the list.
    #[error("index out of range")]
    OutOfRange,
    /// The permit of a [`PermitExpirableSemaphore`](crate::PermitExpirableSemaphore) is not held: it was released, its lease ended, or it never existed.
    #[error("permit {0} has already been released or doesn't exist")]
    PermitNotHeld(String),
    /// No replica confirmed a lock write within `replicas_sync_timeout` although replicas are connected.
    #[error("none of the replicas were synced; increase replicas_sync_timeout or disable check_lock_synced_replicas")]
    NoSyncedReplicas,
    /// The map's [`MapLoader`](crate::MapLoader) failed; the map stored nothing.
    #[error("map loader failed: {0}")]
    Loader(#[source] BoxError),
    /// The map's [`MapWriter`](crate::MapWriter) failed after its retries; Redis keeps the change.
    #[error("map writer failed: {0}")]
    Writer(#[source] BoxError),
    /// The operation is disabled on this queue or topic, Redisson's `OperationDisabledException`.
    #[error("operation {0} is disabled")]
    OperationDisabled(String),
}

/// Result alias used by every fallible redissun call.
pub type Result<T> = std::result::Result<T, Error>;

impl From<redis::RedisError> for Error {
    fn from(error: redis::RedisError) -> Self {
        Error::Redis(error.to_string())
    }
}

impl From<redis::ParsingError> for Error {
    fn from(error: redis::ParsingError) -> Self {
        Error::Redis(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_are_stable() {
        assert_eq!(Error::Redis("boom".into()).to_string(), "redis error: boom");
        assert_eq!(Error::Codec("bad".into()).to_string(), "codec error: bad");
        assert_eq!(
            Error::Config("missing".into()).to_string(),
            "configuration error: missing"
        );
        assert_eq!(
            Error::LockNotHeld.to_string(),
            "lock is not held by the current owner"
        );
        assert_eq!(Error::Timeout.to_string(), "operation timed out");
        assert_eq!(
            Error::Unsupported("rename".into()).to_string(),
            "unsupported operation: rename"
        );
        assert_eq!(Error::OutOfRange.to_string(), "index out of range");
        assert_eq!(Error::Lagged(3).to_string(), "subscriber missed 3 messages");
        let loader = Error::Loader("db down".into());
        assert_eq!(loader.to_string(), "map loader failed: db down");
        assert!(std::error::Error::source(&loader).is_some());
        let writer = Error::Writer("db down".into());
        assert_eq!(writer.to_string(), "map writer failed: db down");
        assert!(std::error::Error::source(&writer).is_some());
    }
}
