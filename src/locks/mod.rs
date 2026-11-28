mod acquire;
pub(crate) mod fair;
pub(crate) mod fair_lock;
pub(crate) mod fenced_lock;
mod guard;
pub(crate) mod multi_lock;
pub(crate) mod non_reentrant_lock;
mod request;
pub(crate) mod rw_lock;
mod scripts;
pub(crate) mod spin_lock;
pub(crate) mod sync;
mod watchdog;

pub(crate) use acquire::{acquire, acquire_with};
pub use guard::LockGuard;
pub use non_reentrant_lock::NonReentrantLock;
pub use request::{Lock, LockRequest};
pub(crate) use scripts::{READ_FORCE_UNLOCK, READ_IS_LOCKED, WRITE_FORCE_UNLOCK};
pub use spin_lock::{BackOff, SpinLock};
pub(crate) use sync::LockSettings;

use crate::client::request::Request;
use crate::error::{Error, Result};
use crate::lua::Lua;
use crate::object::{millis as to_millis, tagged, Key};
use bytes::Bytes;
use scripts::{
    READ_RELEASE, READ_RENEW, READ_UNLOCK_MESSAGE, RELEASE, RENEW, UNLOCK_MESSAGE, WRITE_RELEASE,
};
use std::time::Duration;
use sync::{synced_eval, with_sync_retry};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Exclusive,
    Read,
    Write,
    Fair,
    Fenced,
    /// Redisson's `RedissonNonReentrantLock`: the exclusive lock without reentry.
    NonReentrant,
    /// Redisson's `RedissonSpinLock`: no pub/sub, waiters poll with a back-off.
    Spin,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wait {
    Once,
    For(Duration),
    Forever,
}

pub(crate) fn write_field(owner: &str) -> String {
    format!("{owner}:write")
}

fn timeout_prefix(key: &Key, owner: &str) -> String {
    format!("{}:{}:rwlock_timeout", key.redis_key(), owner)
}

pub(crate) fn token_key(key: &Key) -> String {
    format!("redissun__lock_token:{}", key.redis_key())
}

pub(crate) fn channel(name: &str) -> String {
    format!("redissun__unlock__{name}")
}

fn lease_arg(duration: Duration) -> Result<Bytes> {
    Ok(Bytes::from(to_millis(duration)?.to_string()))
}

fn unlock_latch(key: &Key, request: &str) -> String {
    format!("redissun__unlock_latch:{}:{request}", tagged(key.name()))
}

pub(crate) fn held_field(owner: &str, mode: Mode) -> String {
    match mode {
        Mode::Write => write_field(owner),
        _ => owner.to_string(),
    }
}

pub(crate) async fn release(key: &Key, owner: &str, lease: Duration, mode: Mode) -> Result<()> {
    let request = Uuid::new_v4().to_string();
    with_sync_retry(&key.core.retry, || {
        release_inner(key, owner, lease, mode, &request)
    })
    .await
}

async fn release_inner(
    key: &Key,
    owner: &str,
    lease: Duration,
    mode: Mode,
    request: &str,
) -> Result<()> {
    let latch = unlock_latch(key, request);
    let latch_ttl = Bytes::from(key.core.retry.unlock_latch_ttl().as_millis().to_string());
    let (script, keys, args): (&Lua, Vec<String>, Vec<Bytes>) = match mode {
        Mode::Read => (
            &READ_RELEASE,
            vec![
                key.redis_key(),
                channel(key.name()),
                timeout_prefix(key, owner),
                key.redis_key(),
                latch.clone(),
            ],
            vec![
                Bytes::from_static(UNLOCK_MESSAGE.as_bytes()),
                Bytes::from(owner.to_string()),
                latch_ttl,
            ],
        ),
        Mode::Write => (
            &WRITE_RELEASE,
            vec![key.redis_key(), channel(key.name()), latch.clone()],
            vec![
                Bytes::from_static(READ_UNLOCK_MESSAGE.as_bytes()),
                lease_arg(lease)?,
                Bytes::from(write_field(owner)),
                latch_ttl,
            ],
        ),
        Mode::Fair => (
            &fair::RELEASE,
            [fair::keys(key), vec![latch.clone()]].concat(),
            vec![
                Bytes::from_static(UNLOCK_MESSAGE.as_bytes()),
                lease_arg(lease)?,
                Bytes::from(owner.to_string()),
                fair::now_millis(),
                latch_ttl,
                Bytes::from(fair::channel_prefix(key.name())),
            ],
        ),
        Mode::Spin => (
            &scripts::SPIN_RELEASE,
            vec![key.redis_key(), latch.clone()],
            vec![lease_arg(lease)?, Bytes::from(owner.to_string()), latch_ttl],
        ),
        Mode::Exclusive | Mode::Fenced | Mode::NonReentrant => (
            &RELEASE,
            vec![key.redis_key(), latch.clone()],
            vec![
                lease_arg(lease)?,
                Bytes::from(owner.to_string()),
                Bytes::from(channel(key.name())),
                Bytes::from_static(UNLOCK_MESSAGE.as_bytes()),
                latch_ttl,
            ],
        ),
    };
    // The unlock latch makes the script safe to send again: a second run returns what the first one stored, as in Redisson.
    let outcome: Option<i64> = synced_eval(key, script, keys, args, true).await?;
    let core = key.core.clone();
    tokio::spawn(async move {
        let mut cmd = redis::cmd("DEL");
        cmd.arg(&latch);
        let _: Result<i64> = core.query(Request::new(cmd).key(latch.as_bytes())).await;
    });
    outcome.map(|_| ()).ok_or(Error::LockNotHeld)
}

pub(crate) async fn renew(key: &Key, owner: &str, lease: Duration, mode: Mode) -> Result<bool> {
    let (script, keys, args): (&Lua, Vec<String>, Vec<Bytes>) = match mode {
        Mode::Read => (
            &READ_RENEW,
            vec![key.redis_key(), key.redis_key()],
            vec![lease_arg(lease)?, Bytes::from(owner.to_string())],
        ),
        _ => (
            &RENEW,
            vec![key.redis_key()],
            vec![lease_arg(lease)?, Bytes::from(held_field(owner, mode))],
        ),
    };
    let renewed: i64 = synced_eval(key, script, keys, args, true).await?;
    Ok(renewed == 1)
}

pub(crate) async fn force_unlock(
    key: &Key,
    script: &Lua,
    keys: Vec<String>,
    args: Vec<Bytes>,
) -> Result<bool> {
    with_sync_retry(&key.core.retry, || async {
        let removed: i64 = synced_eval(key, script, keys.clone(), args.clone(), true).await?;
        Ok(removed == 1)
    })
    .await
}

pub(crate) fn unlock_message() -> Bytes {
    Bytes::from_static(UNLOCK_MESSAGE.as_bytes())
}

pub(crate) fn read_unlock_message() -> Bytes {
    Bytes::from_static(READ_UNLOCK_MESSAGE.as_bytes())
}

pub(crate) async fn is_locked(key: &Key) -> Result<bool> {
    let found: i64 = key.query(key.key_cmd("EXISTS")).await?;
    Ok(found > 0)
}

pub(crate) async fn is_held_by_current(key: &Key, mode: Mode) -> Result<bool> {
    let field = held_field(&key.core.owner(), mode);
    let mut cmd = key.key_cmd("HEXISTS");
    cmd.arg(field);
    let held: bool = key.query(cmd).await?;
    Ok(held)
}

pub(crate) async fn hold_count(key: &Key, mode: Mode) -> Result<u64> {
    let field = held_field(&key.core.owner(), mode);
    let mut cmd = key.key_cmd("HGET");
    cmd.arg(field);
    let count: Option<u64> = key.query(cmd).await?;
    Ok(count.unwrap_or(0))
}
