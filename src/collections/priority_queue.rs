//! [`PriorityQueue`], Redisson's `RPriorityQueue`: a Redis list kept in order by the client, under the lock
//! `redissun_sortedset_lock:{name}`, so the front is always the smallest value.

use crate::codec::Codec;
use crate::collections::list;
use crate::collections::map::ops::KeyLock;
use crate::collections::vec_deque::VecDeque;
use crate::error::{Error, Result};
use crate::lua::Lua;
use crate::object::{prefix_name, suffix_name, HasKey, Key};
use bytes::Bytes;
use futures::Stream;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::cmp::Ordering;
use std::fmt;
use std::sync::{Arc, LazyLock};

/// Redisson's insert: before the value at `ARGV[1]`, or at the back when the index is past the end.
static INSERT: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local len = redis.call('llen', KEYS[1]);\
         if tonumber(ARGV[1]) < len then \
             local pivot = redis.call('lindex', KEYS[1], ARGV[1]);\
             redis.call('linsert', KEYS[1], 'before', pivot, ARGV[2]);\
             return;\
         end;\
         redis.call('rpush', KEYS[1], ARGV[2]);",
    )
});

/// Redisson's `BaseRedissonList.remove(index)` for an index other than 0.
static REMOVE_AT: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local v = redis.call('lindex', KEYS[1], ARGV[1]); \
         redis.call('lset', KEYS[1], ARGV[1], 'DELETED_BY_REDISSON');\
         redis.call('lrem', KEYS[1], 1, 'DELETED_BY_REDISSON');\
         return v",
    )
});

/// How two values compare: the queue keeps the smallest at the front.
pub type PriorityOrder<V> = Arc<dyn Fn(&V, &V) -> Ordering + Send + Sync>;

/// A distributed priority queue, Redisson's `RPriorityQueue`: a Redis list that every client keeps sorted, smallest
/// value first.
///
/// Writes take the lock `redissun_sortedset_lock:{name}` and find their place by binary search, one `LINDEX` per
/// step, as in Redisson, so a push costs O(log n) round trips. Every client must order the values the same way:
/// [`Client::priority_queue`](crate::Client::priority_queue) uses `V`'s [`Ord`],
/// [`Client::priority_queue_by`](crate::Client::priority_queue_by) a named comparator that
/// [`try_set_comparator`](PriorityQueue::try_set_comparator) records for the others to check.
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// let jobs = client.priority_queue::<u32>("jobs");
/// jobs.push(&5).await?;
/// jobs.push(&1).await?;
/// assert_eq!(jobs.pop().await?, Some(1));
/// # Ok(())
/// # }
/// ```
pub struct PriorityQueue<V, C: Codec> {
    key: Key,
    codec: C,
    order: PriorityOrder<V>,
    comparator: Option<Arc<str>>,
}

impl<V, C: Codec> Clone for PriorityQueue<V, C> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            codec: self.codec.clone(),
            order: self.order.clone(),
            comparator: self.comparator.clone(),
        }
    }
}

impl<V, C: Codec> fmt::Debug for PriorityQueue<V, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, "PriorityQueue")
    }
}

fn comparator_name(name: &str) -> String {
    suffix_name(name, "redissun_sortedset_comparator")
}

impl<V, C: Codec> HasKey for PriorityQueue<V, C> {
    fn key(&self) -> &Key {
        &self.key
    }

    fn companions(&self) -> std::vec::Vec<String> {
        vec![comparator_name(self.key.name())]
    }

    fn renamed_companions(&self, new_name: &str) -> Option<std::vec::Vec<String>> {
        Some(vec![comparator_name(new_name)])
    }
}

impl<V, C: Codec> PriorityQueue<V, C> {
    pub(crate) fn new(
        key: Key,
        codec: C,
        order: PriorityOrder<V>,
        comparator: Option<Arc<str>>,
    ) -> Self {
        Self {
            key,
            codec,
            order,
            comparator,
        }
    }

    fn lock_name(&self) -> String {
        prefix_name("redissun_sortedset_lock", self.key.name())
    }
}

impl<V, C> PriorityQueue<V, C>
where
    V: Serialize + DeserializeOwned + Send + Sync,
    C: Codec,
{
    fn decode(&self, raw: Option<Bytes>) -> Result<Option<V>> {
        raw.map(|bytes| self.codec.decode(&bytes)).transpose()
    }

    /// Fails when the queue records another comparator than this handle's, Redisson's `checkComparator`.
    async fn check_comparator(&self) -> Result<()> {
        let mut cmd = redis::cmd("GET");
        cmd.arg(comparator_name(self.key.name()));
        let recorded: Option<String> = self.key.read(cmd).await?;
        match recorded {
            Some(recorded) if Some(recorded.as_str()) != self.comparator.as_deref() => {
                Err(Error::Config(format!(
                    "priority queue {} is ordered by the comparator '{recorded}', not by this handle's",
                    self.key.name()
                )))
            }
            _ => Ok(()),
        }
    }

    /// Records this handle's comparator name for the queue if none is recorded, Redisson's `trySetComparator`. Resolves
    /// to whether it was recorded. A handle from [`Client::priority_queue`](crate::Client::priority_queue) orders by
    /// [`Ord`] and has no name: it is an [`Error::Config`].
    #[doc(alias = "trySetComparator")]
    pub async fn try_set_comparator(&self) -> Result<bool> {
        let Some(name) = &self.comparator else {
            return Err(Error::Config(
                "a priority queue ordered by Ord has no comparator name to record".into(),
            ));
        };
        let mut cmd = redis::cmd("SETNX");
        cmd.arg(comparator_name(self.key.name())).arg(name.as_ref());
        let set: i64 = self.key.query(cmd).await?;
        Ok(set == 1)
    }

    /// The name of this handle's comparator, `None` for [`Ord`].
    pub fn comparator(&self) -> Option<&str> {
        self.comparator.as_deref()
    }

    async fn value_at(&self, index: i64, master: bool) -> Result<Option<V>> {
        let mut cmd = redis::cmd("LINDEX");
        cmd.arg(self.key.redis_key()).arg(index);
        let raw: Option<Bytes> = if master {
            self.key.query(cmd).await?
        } else {
            self.key.read(cmd).await?
        };
        self.decode(raw)
    }

    async fn raw_len(&self, master: bool) -> Result<i64> {
        let cmd = self.key.key_cmd("LLEN");
        if master {
            self.key.query(cmd).await
        } else {
            self.key.read(cmd).await
        }
    }

    /// Redisson's `binarySearch`: `Ok(index)` of an equal value, or `Err(index)` where it would go.
    async fn search(&self, value: &V, master: bool) -> Result<std::result::Result<i64, i64>> {
        let mut low = 0i64;
        let mut high = self.raw_len(master).await? - 1;
        while low <= high {
            let index = low + (high - low) / 2;
            let Some(at) = self.value_at(index, master).await? else {
                // The list shrank under a read without the lock.
                return Ok(Err(0));
            };
            match (self.order)(value, &at) {
                Ordering::Equal => return Ok(Ok(index)),
                Ordering::Less => high = index - 1,
                Ordering::Greater => low = index + 1,
            }
        }
        Ok(Err(low))
    }

    async fn locked<T, F, Fut>(&self, body: F) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let lock = KeyLock::acquire_named(&self.key, self.lock_name()).await?;
        let result = body().await;
        lock.release(result).await
    }

    /// Adds `value` in order, right after an equal value if there is one (which one is not defined, as in Redisson), Redisson's `add` and `offer`.
    #[doc(alias = "add")]
    #[doc(alias = "offer")]
    pub async fn push(&self, value: &V) -> Result<()> {
        let encoded = self.codec.encode(value)?;
        self.locked(move || async move {
            self.check_comparator().await?;
            let index = match self.search(value, true).await? {
                Ok(found) => found + 1,
                Err(at) => at,
            };
            self.key
                .core
                .eval_once::<()>(
                    &INSERT,
                    vec![self.key.redis_key()],
                    vec![Bytes::from(index.to_string()), encoded],
                )
                .await
        })
        .await
    }

    /// Adds every value, one locked insert each, Redisson's `addAll`.
    #[doc(alias = "addAll")]
    pub async fn extend<'a>(&self, values: impl IntoIterator<Item = &'a V>) -> Result<()>
    where
        V: 'a,
    {
        for value in values {
            self.push(value).await?;
        }
        Ok(())
    }

    /// Removes and returns the smallest value, Redisson's `poll`.
    #[doc(alias = "poll")]
    pub async fn pop(&self) -> Result<Option<V>> {
        if self.raw_len(false).await? == 0 {
            return Ok(None);
        }
        self.locked(move || async move {
            let mut cmd = redis::cmd("LPOP");
            cmd.arg(self.key.redis_key());
            let raw: Option<Bytes> = self.key.query_once(cmd).await?;
            self.decode(raw)
        })
        .await
    }

    /// Removes and returns up to `limit` of the smallest values, smallest first, Redisson's `poll(limit)`.
    #[doc(alias = "poll")]
    pub async fn pop_many(&self, limit: usize) -> Result<std::vec::Vec<V>> {
        self.locked(move || list::pop_many(&self.key, &self.codec, true, limit))
            .await
    }

    /// Moves the largest value to the front of `to` and returns it (`RPOPLPUSH`), Redisson's
    /// `pollLastAndOfferFirstTo`.
    #[doc(alias = "pollLastAndOfferFirstTo")]
    pub async fn pop_back_push_front<D: Codec>(&self, to: &VecDeque<V, D>) -> Result<Option<V>> {
        if self.raw_len(false).await? == 0 {
            return Ok(None);
        }
        self.locked(move || async move {
            let mut cmd = redis::cmd("RPOPLPUSH");
            cmd.arg(self.key.redis_key()).arg(to.key().redis_key());
            let raw: Option<Bytes> = self.key.query_once(cmd).await?;
            self.decode(raw)
        })
        .await
    }

    /// The smallest value without removing it, Redisson's `peek`.
    #[doc(alias = "peek")]
    #[doc(alias = "element")]
    pub async fn front(&self) -> Result<Option<V>> {
        self.value_at(0, false).await
    }

    /// The value at `index` in the order, Redisson's `get(index)`.
    pub async fn get(&self, index: usize) -> Result<Option<V>> {
        self.value_at(i64::try_from(index).unwrap_or(i64::MAX), false)
            .await
    }

    /// Whether a value comparing equal to `value` is in the queue, found by binary search.
    pub async fn contains(&self, value: &V) -> Result<bool> {
        self.check_comparator().await?;
        Ok(self.search(value, false).await?.is_ok())
    }

    /// Removes one value comparing equal to `value`; returns whether one was removed. Redisson's `remove(Object)`.
    pub async fn remove(&self, value: &V) -> Result<bool> {
        self.locked(move || async move {
            self.check_comparator().await?;
            let Ok(index) = self.search(value, true).await? else {
                return Ok(false);
            };
            if index == 0 {
                let mut cmd = redis::cmd("LPOP");
                cmd.arg(self.key.redis_key());
                let _: Option<Bytes> = self.key.query_once(cmd).await?;
            } else {
                let _: Option<Bytes> = self
                    .key
                    .core
                    .eval_once(
                        &REMOVE_AT,
                        vec![self.key.redis_key()],
                        vec![Bytes::from(index.to_string())],
                    )
                    .await?;
            }
            Ok(true)
        })
        .await
    }

    /// Removes one value comparing equal to each of `values`; returns whether any was removed. Redisson's `removeAll`.
    #[doc(alias = "removeAll")]
    pub async fn remove_many<'a>(&self, values: impl IntoIterator<Item = &'a V>) -> Result<bool>
    where
        V: 'a,
    {
        let mut changed = false;
        for value in values {
            changed |= self.remove(value).await?;
        }
        Ok(changed)
    }

    /// Keeps only the values for which `keep` returns `true`; returns whether any was removed. Redisson's `retainAll`.
    #[doc(alias = "retainAll")]
    pub async fn retain(&self, mut keep: impl FnMut(&V) -> bool + Send) -> Result<bool> {
        self.locked(move || async move {
            let raw: std::vec::Vec<Bytes> = self
                .key
                .query({
                    let mut cmd = redis::cmd("LRANGE");
                    cmd.arg(self.key.redis_key()).arg(0).arg(-1);
                    cmd
                })
                .await?;
            let mut changed = false;
            for bytes in raw {
                let value: V = self.codec.decode(&bytes)?;
                if !keep(&value) {
                    let mut cmd = redis::cmd("LREM");
                    cmd.arg(self.key.redis_key()).arg(1).arg(bytes.as_ref());
                    let removed: i64 = self.key.query_once(cmd).await?;
                    changed |= removed > 0;
                }
            }
            Ok(changed)
        })
        .await
    }

    /// Every value in order (`LRANGE 0 -1`), Redisson's `readAll`.
    #[doc(alias = "readAll")]
    pub async fn to_vec(&self) -> Result<std::vec::Vec<V>> {
        list::read_all(&self.key, &self.codec).await
    }

    /// The number of values.
    #[doc(alias = "size")]
    pub async fn len(&self) -> Result<usize> {
        list::len(&self.key).await
    }

    /// Whether the queue has no values.
    pub async fn is_empty(&self) -> Result<bool> {
        Ok(self.len().await? == 0)
    }

    /// Deletes the values and the recorded comparator, Redisson's `clear`.
    pub async fn clear(&self) -> Result<()> {
        crate::Object::del(self).await.map(drop)
    }

    /// Streams the values in order, reading the list in pages of 100. Changes made while it runs can make it skip or
    /// repeat a value.
    pub fn iter(&self) -> impl Stream<Item = Result<V>> + '_ {
        list::pages(&self.key, &self.codec)
    }
}
