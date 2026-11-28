//! [`BoundedQueue`], Redisson's `RBoundedBlockingQueue`: a Redis list with a capacity, counted by the semaphore
//! `redissun_bqs:{name}`, so a push waits while the queue is full.

use crate::codec::Codec;
use crate::collections::list;
use crate::collections::vec_deque::VecDeque;
use crate::coordination::semaphore::{channel, Semaphore};
use crate::error::Result;
use crate::lua::Lua;
use crate::object::{prefix_name, HasKey, Key};
use crate::pending::Pending;
use crate::wait::wait_on;
use bytes::Bytes;
use futures::Stream;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::borrow::Borrow;
use std::fmt;
use std::sync::LazyLock;
use std::time::Duration;
use tokio::time::Instant;

/// Redisson's `RedissonQueueSemaphore.tryAcquire`: takes `ARGV[1]` permits and pushes the values, or does nothing.
static TRY_PUSH: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local value = redis.call('get', KEYS[1]); \
         assert(value ~= false, 'Capacity of queue ' .. KEYS[1] .. ' has not been set'); \
         if (tonumber(value) >= tonumber(ARGV[1])) then \
             redis.call('decrby', KEYS[1], ARGV[1]); \
             redis.call('rpush', KEYS[2], unpack(ARGV, 2, #ARGV));\
             return 1; \
         end; \
         return 0;",
    )
});

static REMOVE_ALL: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local count = 0; \
         for i = 1, #ARGV, 1 do \
             if redis.call('lrem', KEYS[1], 0, ARGV[i]) == 1 then \
                 count = count + 1; \
             end; \
         end; \
         if count > 0 then \
             local value = redis.call('incrby', KEYS[2], count); \
             redis.call('publish', KEYS[3], value); \
             return 1;\
         end;\
         return 0 ",
    )
});

static POLL: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local res = redis.call('lpop', KEYS[1]);\
         if res ~= false then \
             local value = redis.call('incrby', KEYS[2], ARGV[1]); \
             redis.call('publish', KEYS[3], value); \
         end;\
         return res;",
    )
});

static DRAIN: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local vals = redis.call('lrange', KEYS[1], 0, -1); \
         redis.call('del', KEYS[1]); \
         if #vals > 0 then \
             local value = redis.call('incrby', KEYS[2], #vals); \
             redis.call('publish', KEYS[3], value); \
         end; \
         return vals",
    )
});

static DRAIN_MAX: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local elemNum = math.min(ARGV[1], redis.call('llen', KEYS[1])) - 1;\
         local vals = redis.call('lrange', KEYS[1], 0, elemNum); \
         redis.call('ltrim', KEYS[1], elemNum + 1, -1); \
         if #vals > 0 then \
             local value = redis.call('incrby', KEYS[2], #vals); \
             redis.call('publish', KEYS[3], value); \
         end; \
         return vals",
    )
});

static TRY_SET_CAPACITY: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local value = redis.call('get', KEYS[1]); \
         if (value == false) then \
             redis.call('set', KEYS[1], ARGV[1]); \
             redis.call('publish', KEYS[2], ARGV[1]); \
             return 1;\
         end;\
         return 0;",
    )
});

static CLEAR: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local len = redis.call('llen', KEYS[1]); \
         if len > 0 then \
             redis.call('del', KEYS[1]); \
             local value = redis.call('incrby', KEYS[2], len); \
             redis.call('publish', KEYS[3], value); \
         end; ",
    )
});

/// A distributed queue with a capacity, Redisson's `RBoundedBlockingQueue`: a push waits while the queue is full, a
/// pop frees a place.
///
/// The free places are the permits of the semaphore `redissun_bqs:{name}`, which
/// [`init_capacity`](BoundedQueue::init_capacity) sets once. Pushing before that is an error from the server.
/// Every value is sent once, never retried, so a push is not applied twice.
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// use std::time::Duration;
///
/// let jobs = client.bounded_queue::<String>("jobs");
/// jobs.init_capacity(100).await?;
/// jobs.push("job-1").await?;
/// if jobs.push("job-2").timeout(Duration::from_secs(1)).await?.is_none() {
///     // the queue stayed full for a second
/// }
/// let next = jobs.pop_wait().await?;
/// # Ok(())
/// # }
/// ```
pub struct BoundedQueue<V, C: Codec> {
    deque: VecDeque<V, C>,
    key: Key,
    codec: C,
}

impl<V, C: Codec> Clone for BoundedQueue<V, C> {
    fn clone(&self) -> Self {
        Self {
            deque: self.deque.clone(),
            key: self.key.clone(),
            codec: self.codec.clone(),
        }
    }
}

impl<V, C: Codec> fmt::Debug for BoundedQueue<V, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, "BoundedQueue")
    }
}

fn semaphore_name(name: &str) -> String {
    prefix_name("redissun_bqs", name)
}

impl<V, C: Codec> HasKey for BoundedQueue<V, C> {
    fn key(&self) -> &Key {
        &self.key
    }

    fn companions(&self) -> std::vec::Vec<String> {
        vec![semaphore_name(self.key.name())]
    }

    fn renamed_companions(&self, new_name: &str) -> Option<std::vec::Vec<String>> {
        Some(vec![semaphore_name(new_name)])
    }
}

impl<V, C: Codec> BoundedQueue<V, C> {
    pub(crate) fn new(key: Key, codec: C) -> Self {
        Self {
            deque: VecDeque::new(key.clone(), codec.clone()),
            key,
            codec,
        }
    }

    fn semaphore(&self) -> String {
        semaphore_name(self.key.name())
    }

    /// The main list, the semaphore and its channel: `KEYS[1..3]` of the scripts that free places.
    fn keys(&self) -> std::vec::Vec<String> {
        let semaphore = self.semaphore();
        let channel = channel(&semaphore);
        vec![self.key.redis_key(), semaphore, channel]
    }

    async fn release(&self, permits: u64) -> Result<()> {
        Semaphore::new(Key::new(self.key.core.clone(), self.semaphore()))
            .release(permits)
            .await
    }
}

impl<V, C> BoundedQueue<V, C>
where
    V: Serialize + DeserializeOwned + Send + Sync,
    C: Codec,
{
    fn decode(&self, raw: Option<Bytes>) -> Result<Option<V>> {
        raw.map(|bytes| self.codec.decode(&bytes)).transpose()
    }

    /// Sets the capacity if none is set yet, Redisson's `trySetCapacity`. Resolves to whether it was set.
    #[doc(alias = "trySetCapacity")]
    pub async fn init_capacity(&self, capacity: usize) -> Result<bool> {
        let semaphore = self.semaphore();
        let set: i64 = self
            .key
            .core
            .eval(
                &TRY_SET_CAPACITY,
                vec![semaphore.clone(), channel(&semaphore)],
                vec![Bytes::from(capacity.to_string())],
            )
            .await?;
        Ok(set == 1)
    }

    /// The free places, Redisson's `remainingCapacity`; 0 before [`init_capacity`](BoundedQueue::init_capacity).
    #[doc(alias = "remainingCapacity")]
    pub async fn remaining_capacity(&self) -> Result<usize> {
        let mut cmd = redis::cmd("GET");
        cmd.arg(self.semaphore());
        let permits: Option<i64> = self.key.query(cmd).await?;
        Ok(usize::try_from(permits.unwrap_or(0)).unwrap_or(0))
    }

    async fn try_push_encoded(&self, values: &[Bytes]) -> Result<bool> {
        let mut args = vec![Bytes::from(values.len().to_string())];
        args.extend(values.iter().cloned());
        let pushed: i64 = self
            .key
            .core
            .eval_once(
                &TRY_PUSH,
                vec![self.semaphore(), self.key.redis_key()],
                args,
            )
            .await?;
        Ok(pushed == 1)
    }

    /// Adds `value` at the back if there is a free place, Redisson's `offer`. Resolves to whether it was added.
    #[doc(alias = "offer")]
    pub async fn try_push<Q>(&self, value: &Q) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + Sync,
    {
        let encoded = self.codec.encode(value)?;
        self.try_push_encoded(&[encoded]).await
    }

    /// Adds every value at the back if there are places for all of them, else none, Redisson's `addAll`. Resolves to
    /// whether they were added; an empty input adds nothing and resolves to `false`.
    #[doc(alias = "addAll")]
    pub async fn try_extend<'a, Q>(&self, values: impl IntoIterator<Item = &'a Q>) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + Sync + 'a,
    {
        let encoded = list::encode_all(&self.codec, values)?;
        if encoded.is_empty() {
            return Ok(false);
        }
        self.try_push_encoded(&encoded).await
    }

    /// Adds `value` at the back, waiting for a free place, Redisson's `put` (and `offer(e, timeout)` with
    /// `.timeout(d)`, which then resolves to `None` when no place came free in time).
    #[doc(alias = "put")]
    pub fn push<'a, Q>(&'a self, value: &Q) -> Pending<'a, ()>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + Sync,
    {
        let encoded = self.codec.encode(value);
        Pending::new(move |wait: Option<Duration>| async move {
            let encoded = [encoded?];
            if self.try_push_encoded(&encoded).await? {
                return Ok(Some(()));
            }
            if wait.is_some_and(|wait| wait.is_zero()) {
                return Ok(None);
            }
            let deadline = wait.map(|wait| Instant::now() + wait);
            let semaphore = self.semaphore();
            let (queue, values) = (self, &encoded);
            wait_on(
                &self.key.core,
                &channel(&semaphore),
                deadline,
                move || async move { Ok(queue.try_push_encoded(values).await?.then_some(())) },
            )
            .await
        })
    }

    /// Removes and returns the front value, freeing its place, Redisson's `poll`.
    #[doc(alias = "poll")]
    pub async fn pop(&self) -> Result<Option<V>> {
        let raw: Option<Bytes> = self
            .key
            .core
            .eval_once(&POLL, self.keys(), vec![Bytes::from_static(b"1")])
            .await?;
        self.decode(raw)
    }

    /// Removes and returns the front value, waiting for one, Redisson's `take` (and `poll(timeout)` with
    /// `.timeout(d)`). The timeout is rounded like [`VecDeque::pop_front_wait`].
    #[doc(alias = "take")]
    pub fn pop_wait(&self) -> Pending<'_, V> {
        Pending::new(move |wait: Option<Duration>| async move {
            let got = match wait {
                Some(wait) => self.deque.pop_front_wait().timeout(wait).await?,
                None => Some(self.deque.pop_front_wait().await?),
            };
            if got.is_some() {
                self.release(1).await?;
            }
            Ok(got)
        })
    }

    /// Moves the back value to the front of `to` and returns it, waiting for one, Redisson's
    /// `pollLastAndOfferFirstTo(queue, timeout)` and `takeLastAndOfferFirstTo`.
    #[doc(alias = "pollLastAndOfferFirstTo")]
    #[doc(alias = "takeLastAndOfferFirstTo")]
    pub fn pop_back_push_front_wait<'a, D: Codec>(
        &'a self,
        to: &'a VecDeque<V, D>,
    ) -> Pending<'a, V> {
        Pending::new(move |wait: Option<Duration>| async move {
            let got = match wait {
                Some(wait) => {
                    self.deque
                        .pop_back_push_front_wait(to)
                        .timeout(wait)
                        .await?
                }
                None => Some(self.deque.pop_back_push_front_wait(to).await?),
            };
            if got.is_some() {
                self.release(1).await?;
            }
            Ok(got)
        })
    }

    /// Removes and returns up to `limit` values from the front, freeing their places, Redisson's
    /// `drainTo(collection, max)`.
    #[doc(alias = "drainTo")]
    pub async fn pop_many(&self, limit: usize) -> Result<std::vec::Vec<V>> {
        if limit == 0 {
            return Ok(std::vec::Vec::new());
        }
        let raw: std::vec::Vec<Bytes> = self
            .key
            .core
            .eval(
                &DRAIN_MAX,
                self.keys(),
                vec![Bytes::from(limit.to_string())],
            )
            .await?;
        list::decode_all(&self.codec, &raw)
    }

    /// Removes and returns every value, freeing their places, Redisson's `drainTo(collection)`.
    #[doc(alias = "drainTo")]
    pub async fn drain(&self) -> Result<std::vec::Vec<V>> {
        let raw: std::vec::Vec<Bytes> = self
            .key
            .core
            .eval(&DRAIN, self.keys(), std::vec::Vec::new())
            .await?;
        list::decode_all(&self.codec, &raw)
    }

    /// Removes every value equal to `value`, freeing their places; returns whether one was removed. Redisson's
    /// `remove(Object)`.
    #[doc(alias = "remove")]
    pub async fn remove_value<Q>(&self, value: &Q) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + Sync,
    {
        self.remove_values(std::iter::once(value)).await
    }

    /// Removes every value equal to one of `values`, freeing their places; returns whether one was removed. Redisson's
    /// `removeAll`.
    #[doc(alias = "removeAll")]
    pub async fn remove_values<'a, Q>(
        &self,
        values: impl IntoIterator<Item = &'a Q>,
    ) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + Sync + 'a,
    {
        let encoded = list::encode_all(&self.codec, values)?;
        if encoded.is_empty() {
            return Ok(false);
        }
        let removed: i64 = self
            .key
            .core
            .eval(&REMOVE_ALL, self.keys(), encoded)
            .await?;
        Ok(removed == 1)
    }

    /// Deletes every value and frees their places; the capacity stays. Redisson's `clear`.
    pub async fn clear(&self) -> Result<()> {
        self.key
            .core
            .eval::<()>(&CLEAR, self.keys(), std::vec::Vec::new())
            .await
    }

    /// The front value without removing it, Redisson's `peek`.
    #[doc(alias = "peek")]
    pub async fn front(&self) -> Result<Option<V>> {
        self.deque.front().await
    }

    /// Whether a value equal to `value` is in the queue.
    pub async fn contains<Q>(&self, value: &Q) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + Sync,
    {
        self.deque.contains(value).await
    }

    /// Every value from front to back, Redisson's `readAll`.
    #[doc(alias = "readAll")]
    pub async fn to_vec(&self) -> Result<std::vec::Vec<V>> {
        self.deque.to_vec().await
    }

    /// The number of values.
    #[doc(alias = "size")]
    pub async fn len(&self) -> Result<usize> {
        self.deque.len().await
    }

    /// Whether the queue has no values.
    pub async fn is_empty(&self) -> Result<bool> {
        self.deque.is_empty().await
    }

    /// Streams the values from front to back in pages of 100.
    pub fn iter(&self) -> impl Stream<Item = Result<V>> + '_ {
        self.deque.iter()
    }
}
