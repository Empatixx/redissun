//! [`RingBuffer`], Redisson's `RRingBuffer`: a Redis list with a capacity in `redissun_rb:{name}`, where a push past
//! the capacity drops the oldest value.

use crate::codec::Codec;
use crate::collections::list;
use crate::collections::vec_deque::VecDeque;
use crate::error::Result;
use crate::lua::Lua;
use crate::object::{prefix_name, HasKey, Key};
use bytes::Bytes;
use futures::Stream;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::borrow::Borrow;
use std::fmt;
use std::sync::LazyLock;

static SET_CAPACITY: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "redis.call('set', KEYS[2], ARGV[1]); \
         local len = redis.call('llen', KEYS[1]); \
         if len > tonumber(ARGV[1]) then \
             redis.call('ltrim', KEYS[1], len - tonumber(ARGV[1]), -1); \
         end; ",
    )
});

static ADD: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local limit = redis.call('get', KEYS[2]); \
         assert(limit ~= false, 'RingBuffer capacity is not defined'); \
         local size = redis.call('rpush', KEYS[1], ARGV[1]); \
         if size > tonumber(limit) then \
             redis.call('lpop', KEYS[1]); \
         end; \
         return 1; ",
    )
});

static ADD_ALL: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local limit = redis.call('get', KEYS[2]); \
         assert(limit ~= false, 'RingBuffer capacity is not defined'); \
         local size = 0; \
         for i=1, #ARGV,5000 do \
             size = redis.call('rpush', KEYS[1], unpack(ARGV, i, math.min(i+4999, #ARGV))); \
         end; \
         local extraSize = size - tonumber(limit); \
         if extraSize > 0 then \
             redis.call('ltrim', KEYS[1], extraSize, -1); \
         end; \
         return 1; ",
    )
});

static REMAINING: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local limit = redis.call('get', KEYS[2]); \
         assert(limit ~= false, 'RingBuffer capacity is not defined'); \
         local size = redis.call('llen', KEYS[1]); \
         return math.max(tonumber(limit) - size, 0); ",
    )
});

/// A distributed ring buffer, Redisson's `RRingBuffer`: a queue of at most `capacity` values, where a push to a full
/// buffer drops the oldest one.
///
/// The capacity lives in `redissun_rb:{name}`; set it with [`init_capacity`](RingBuffer::init_capacity) or
/// [`set_capacity`](RingBuffer::set_capacity) before the first push, which is otherwise an error from the server.
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// let recent = client.ring_buffer::<String>("recent-logins");
/// recent.init_capacity(3).await?;
/// for user in ["a", "b", "c", "d"] {
///     recent.push(user).await?;
/// }
/// assert_eq!(recent.to_vec().await?, ["b", "c", "d"]);
/// # Ok(())
/// # }
/// ```
pub struct RingBuffer<V, C: Codec> {
    deque: VecDeque<V, C>,
    key: Key,
    codec: C,
}

impl<V, C: Codec> Clone for RingBuffer<V, C> {
    fn clone(&self) -> Self {
        Self {
            deque: self.deque.clone(),
            key: self.key.clone(),
            codec: self.codec.clone(),
        }
    }
}

impl<V, C: Codec> fmt::Debug for RingBuffer<V, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, "RingBuffer")
    }
}

fn settings_name(name: &str) -> String {
    prefix_name("redissun_rb", name)
}

impl<V, C: Codec> HasKey for RingBuffer<V, C> {
    fn key(&self) -> &Key {
        &self.key
    }

    fn companions(&self) -> std::vec::Vec<String> {
        vec![settings_name(self.key.name())]
    }

    fn renamed_companions(&self, new_name: &str) -> Option<std::vec::Vec<String>> {
        Some(vec![settings_name(new_name)])
    }
}

impl<V, C: Codec> RingBuffer<V, C> {
    pub(crate) fn new(key: Key, codec: C) -> Self {
        Self {
            deque: VecDeque::new(key.clone(), codec.clone()),
            key,
            codec,
        }
    }

    fn keys(&self) -> std::vec::Vec<String> {
        vec![self.key.redis_key(), settings_name(self.key.name())]
    }
}

impl<V, C> RingBuffer<V, C>
where
    V: Serialize + DeserializeOwned + Send + Sync,
    C: Codec,
{
    /// Sets the capacity if none is set yet (`SETNX`), Redisson's `trySetCapacity`. Resolves to whether it was set.
    #[doc(alias = "trySetCapacity")]
    pub async fn init_capacity(&self, capacity: usize) -> Result<bool> {
        let mut cmd = redis::cmd("SETNX");
        cmd.arg(settings_name(self.key.name())).arg(capacity);
        let set: i64 = self.key.query(cmd).await?;
        Ok(set == 1)
    }

    /// Sets the capacity and drops the oldest values beyond it, Redisson's `setCapacity`.
    #[doc(alias = "setCapacity")]
    pub async fn set_capacity(&self, capacity: usize) -> Result<()> {
        self.key
            .core
            .eval::<()>(
                &SET_CAPACITY,
                self.keys(),
                vec![Bytes::from(capacity.to_string())],
            )
            .await
    }

    /// The capacity, 0 when none is set, Redisson's `capacity`.
    pub async fn capacity(&self) -> Result<usize> {
        let mut cmd = redis::cmd("GET");
        cmd.arg(settings_name(self.key.name()));
        let capacity: Option<i64> = self.key.query(cmd).await?;
        Ok(usize::try_from(capacity.unwrap_or(0)).unwrap_or(0))
    }

    /// The free places before a push drops the oldest value, Redisson's `remainingCapacity`. Without a capacity it is
    /// an error from the server.
    #[doc(alias = "remainingCapacity")]
    pub async fn remaining_capacity(&self) -> Result<usize> {
        let remaining: i64 = self
            .key
            .core
            .eval(&REMAINING, self.keys(), std::vec::Vec::new())
            .await?;
        Ok(usize::try_from(remaining).unwrap_or(0))
    }

    /// Adds `value` at the back, dropping the oldest value when the buffer is full, Redisson's `add` and `offer`. Sent
    /// once, never retried.
    #[doc(alias = "add")]
    #[doc(alias = "offer")]
    pub async fn push<Q>(&self, value: &Q) -> Result<()>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + Sync,
    {
        let encoded = self.codec.encode(value)?;
        self.key
            .core
            .eval_once::<i64>(&ADD, self.keys(), vec![encoded])
            .await
            .map(drop)
    }

    /// Adds every value at the back and keeps the newest `capacity` ones, Redisson's `addAll`. Sent once, never
    /// retried; an empty input sends nothing.
    #[doc(alias = "addAll")]
    pub async fn extend<'a, Q>(&self, values: impl IntoIterator<Item = &'a Q>) -> Result<()>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + Sync + 'a,
    {
        let encoded = list::encode_all(&self.codec, values)?;
        if encoded.is_empty() {
            return Ok(());
        }
        self.key
            .core
            .eval_once::<i64>(&ADD_ALL, self.keys(), encoded)
            .await
            .map(drop)
    }

    /// Removes and returns the oldest value, Redisson's `poll`.
    #[doc(alias = "poll")]
    pub async fn pop(&self) -> Result<Option<V>> {
        self.deque.pop_front().await
    }

    /// Removes and returns up to `limit` of the oldest values, oldest first, Redisson's `poll(limit)`.
    #[doc(alias = "poll")]
    pub async fn pop_many(&self, limit: usize) -> Result<std::vec::Vec<V>> {
        self.deque.pop_front_many(limit).await
    }

    /// The oldest value without removing it, Redisson's `peek`.
    #[doc(alias = "peek")]
    pub async fn front(&self) -> Result<Option<V>> {
        self.deque.front().await
    }

    /// The newest value without removing it, Redisson's `peekLast`.
    #[doc(alias = "peekLast")]
    pub async fn back(&self) -> Result<Option<V>> {
        self.deque.back().await
    }

    /// The newest `count` values, oldest of them first, Redisson's `readNewest`.
    #[doc(alias = "readNewest")]
    pub async fn newest(&self, count: usize) -> Result<std::vec::Vec<V>> {
        if count == 0 {
            return Ok(std::vec::Vec::new());
        }
        let start = -i64::try_from(count).unwrap_or(i64::MAX);
        self.range(start, -1).await
    }

    /// The oldest `count` values, oldest first, Redisson's `readOldest`.
    #[doc(alias = "readOldest")]
    pub async fn oldest(&self, count: usize) -> Result<std::vec::Vec<V>> {
        if count == 0 {
            return Ok(std::vec::Vec::new());
        }
        self.range(0, i64::try_from(count).unwrap_or(i64::MAX) - 1)
            .await
    }

    async fn range(&self, start: i64, stop: i64) -> Result<std::vec::Vec<V>> {
        let mut cmd = redis::cmd("LRANGE");
        cmd.arg(self.key.redis_key()).arg(start).arg(stop);
        let raw: std::vec::Vec<Bytes> = self.key.read(cmd).await?;
        list::decode_all(&self.codec, &raw)
    }

    /// Whether a value equal to `value` is in the buffer.
    pub async fn contains<Q>(&self, value: &Q) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + Sync,
    {
        self.deque.contains(value).await
    }

    /// Removes the oldest value equal to `value`; returns whether one was removed.
    #[doc(alias = "remove")]
    pub async fn remove_value<Q>(&self, value: &Q) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + Sync,
    {
        self.deque.remove_value(value).await
    }

    /// Every value, oldest first, Redisson's `readAll`.
    #[doc(alias = "readAll")]
    pub async fn to_vec(&self) -> Result<std::vec::Vec<V>> {
        self.deque.to_vec().await
    }

    /// The number of values.
    #[doc(alias = "size")]
    pub async fn len(&self) -> Result<usize> {
        self.deque.len().await
    }

    /// Whether the buffer has no values.
    pub async fn is_empty(&self) -> Result<bool> {
        self.deque.is_empty().await
    }

    /// Deletes the values; the capacity stays. Redisson's `clear`.
    pub async fn clear(&self) -> Result<()> {
        self.deque.clear().await
    }

    /// Streams the values, oldest first, in pages of 100.
    pub fn iter(&self) -> impl Stream<Item = Result<V>> + '_ {
        self.deque.iter()
    }
}
