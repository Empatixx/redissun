//! [`NonReentrantLock`], Redisson's `RedissonNonReentrantLock`.

use super::scripts::FORCE_UNLOCK;
use super::{acquire, channel, force_unlock, is_held_by_current, is_locked, unlock_message};
use super::{LockGuard, LockRequest, Mode, Wait};
use crate::error::Result;
use crate::object::{HasKey, Key};
use bytes::Bytes;
use std::fmt;

/// A distributed lock that its holder cannot take twice, Redisson's `RedissonNonReentrantLock`.
///
/// It is a [`Lock`](crate::Lock) in every other way (the same hash, channel, watchdog and leases), but a second
/// `lock` or `try_lock` by the owner that holds it fails with [`Error::LockReentry`](crate::Error::LockReentry)
/// instead of counting a second hold. The owner is the client with the current tokio task, as for `Lock`.
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// let lock = client.non_reentrant_lock("payment:7");
/// let guard = lock.lock().await?;
/// assert!(matches!(lock.try_lock().await, Err(redissun::Error::LockReentry(_))));
/// guard.unlock().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct NonReentrantLock {
    key: Key,
}

impl fmt::Debug for NonReentrantLock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, "NonReentrantLock")
    }
}

impl From<NonReentrantLock> for crate::locks::multi_lock::LockTarget {
    fn from(lock: NonReentrantLock) -> Self {
        Self::new(lock.key, Mode::NonReentrant)
    }
}

impl HasKey for NonReentrantLock {
    fn key(&self) -> &Key {
        &self.key
    }
}

impl NonReentrantLock {
    pub(crate) fn new(key: Key) -> Self {
        Self { key }
    }

    /// Waits until the lock is acquired. Add `.timeout(duration)` to wait at most that long, or `.lease(duration)` to
    /// set a lease instead of the watchdog. The holder taking it again is an
    /// [`Error::LockReentry`](crate::Error::LockReentry).
    pub fn lock(&self) -> LockRequest<'_> {
        LockRequest::new(&self.key, Mode::NonReentrant)
    }

    /// Acquires the lock when it is free; returns `None` immediately otherwise. The holder trying again is an
    /// [`Error::LockReentry`](crate::Error::LockReentry).
    pub async fn try_lock(&self) -> Result<Option<LockGuard>> {
        acquire(&self.key, None, Wait::Once, Mode::NonReentrant).await
    }

    /// Returns whether any owner holds the lock.
    pub async fn is_locked(&self) -> Result<bool> {
        is_locked(&self.key).await
    }

    /// Returns whether the calling task holds the lock.
    pub async fn is_held_by_current(&self) -> Result<bool> {
        is_held_by_current(&self.key, Mode::NonReentrant).await
    }

    /// Releases the lock regardless of its owner; returns whether it was held.
    pub async fn force_unlock(&self) -> Result<bool> {
        force_unlock(
            &self.key,
            &FORCE_UNLOCK,
            vec![self.key.redis_key()],
            vec![Bytes::from(channel(self.key.name())), unlock_message()],
        )
        .await
    }
}
