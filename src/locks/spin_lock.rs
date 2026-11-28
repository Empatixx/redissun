//! [`SpinLock`], Redisson's `RedissonSpinLock`: a reentrant lock whose waiters poll with a back-off instead of
//! subscribing to a channel.

use super::scripts::SPIN_FORCE_UNLOCK;
use super::{acquire_with, force_unlock, hold_count, is_held_by_current, is_locked};
use super::{LockGuard, LockRequest, Mode, Wait};
use crate::error::{Error, Result};
use crate::object::{HasKey, Key};
use std::fmt;
use std::time::Duration;

/// How a [`SpinLock`] waits between two tries, Redisson's `LockOptions.BackOff`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BackOff {
    /// Pauses from `initial`, multiplied by `multiplier` plus a random jitter of up to one millisecond per failed try,
    /// up to `max`, Redisson's `ExponentialBackOff`. The default: 1 ms, ×2, at most 128 ms.
    Exponential {
        /// The first pause.
        initial: Duration,
        /// The longest pause.
        max: Duration,
        /// How much each pause grows.
        multiplier: u32,
    },
    /// The same pause every time, Redisson's `ConstantBackOff` (64 ms by default there).
    Constant(Duration),
}

impl Default for BackOff {
    fn default() -> Self {
        BackOff::Exponential {
            initial: Duration::from_millis(1),
            max: Duration::from_millis(128),
            multiplier: 2,
        }
    }
}

impl BackOff {
    /// A constant back-off of 64 ms, Redisson's `ConstantBackOff` default.
    pub fn constant() -> Self {
        BackOff::Constant(Duration::from_millis(64))
    }

    fn check(self) -> Result<Self> {
        let positive = match self {
            BackOff::Exponential {
                initial,
                max,
                multiplier,
            } => !initial.is_zero() && !max.is_zero() && multiplier > 0,
            BackOff::Constant(delay) => !delay.is_zero(),
        };
        if positive {
            Ok(self)
        } else {
            Err(Error::Config(
                "a spin lock back-off needs positive delays and multiplier".into(),
            ))
        }
    }

    pub(crate) fn pauses(self) -> Pauses {
        Pauses {
            backoff: self,
            next: match self {
                BackOff::Exponential { initial, .. } => initial,
                BackOff::Constant(delay) => delay,
            },
            fails: 0,
        }
    }
}

/// The pauses of one wait, Redisson's `BackOffPolicy`.
pub(crate) struct Pauses {
    backoff: BackOff,
    next: Duration,
    fails: u32,
}

impl Pauses {
    /// Redisson's `ExponentialBackOffPolicy.getNextSleepPeriod`.
    pub(crate) fn next_pause(&mut self) -> Duration {
        let BackOff::Exponential {
            max, multiplier, ..
        } = self.backoff
        else {
            return self.next;
        };
        if self.next == max {
            return max;
        }
        let result = self.next;
        self.fails += 1;
        let jitter = Duration::from_millis(u64::from(rand_below(self.fails)));
        self.next = (self.next * multiplier + jitter).min(max);
        result
    }
}

/// A number in `0..bound`, from the clock, which is all the jitter needs.
fn rand_below(bound: u32) -> u32 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    nanos % bound.max(1)
}

/// A reentrant distributed lock that waits by polling, Redisson's `RedissonSpinLock`.
///
/// It is the same hash as a [`Lock`](crate::Lock), but a waiter does not subscribe to the unlock channel: it tries
/// again after each pause of its [`BackOff`], and an unlock publishes nothing. That costs more round trips while it
/// waits and saves the pub/sub connection, which suits many short-lived locks. The watchdog and leases work as on a
/// `Lock`.
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// let lock = client.spin_lock("order:42");
/// let guard = lock.lock().await?;
/// // …
/// guard.unlock().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct SpinLock {
    key: Key,
    backoff: BackOff,
}

impl fmt::Debug for SpinLock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, "SpinLock")
    }
}

impl HasKey for SpinLock {
    fn key(&self) -> &Key {
        &self.key
    }
}

impl SpinLock {
    /// With the default exponential back-off, which is always valid.
    pub(crate) fn with_default_backoff(key: Key) -> Self {
        Self {
            key,
            backoff: BackOff::default(),
        }
    }

    pub(crate) fn new(key: Key, backoff: BackOff) -> Result<Self> {
        Ok(Self {
            key,
            backoff: backoff.check()?,
        })
    }

    /// Waits until the lock is acquired, polling with the back-off. Add `.timeout(duration)` to wait at most that
    /// long, or `.lease(duration)` to set a lease instead of the watchdog.
    pub fn lock(&self) -> LockRequest<'_> {
        LockRequest::spinning(&self.key, self.backoff)
    }

    /// Acquires the lock when it is free; returns `None` immediately otherwise.
    pub async fn try_lock(&self) -> Result<Option<LockGuard>> {
        acquire_with(&self.key, None, Wait::Once, Mode::Spin, Some(self.backoff)).await
    }

    /// The back-off this handle waits with.
    pub fn backoff(&self) -> BackOff {
        self.backoff
    }

    /// Returns whether any owner holds the lock.
    pub async fn is_locked(&self) -> Result<bool> {
        is_locked(&self.key).await
    }

    /// Returns whether the calling task holds the lock.
    pub async fn is_held_by_current(&self) -> Result<bool> {
        is_held_by_current(&self.key, Mode::Spin).await
    }

    /// Number of reentrant holds by the calling task.
    pub async fn hold_count(&self) -> Result<u64> {
        hold_count(&self.key, Mode::Spin).await
    }

    /// Releases the lock regardless of its owner; returns whether it was held.
    pub async fn force_unlock(&self) -> Result<bool> {
        force_unlock(
            &self.key,
            &SPIN_FORCE_UNLOCK,
            vec![self.key.redis_key()],
            std::vec::Vec::new(),
        )
        .await
    }
}
