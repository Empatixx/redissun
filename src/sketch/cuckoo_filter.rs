//! [`CuckooFilter`], Redisson's `RCuckooFilter`: a Cuckoo filter of Redis 8 (`CF.*`), which can delete items.

use super::{bools, field_u64, fields, send, Via};
use crate::codec::Codec;
use crate::error::Result;
use crate::object::{HasKey, Key};
use bytes::Bytes;
use redis::Value;
use serde::Serialize;
use std::borrow::Borrow;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;

const OBJECT: &str = "CuckooFilter";

/// **Experimental.** A Cuckoo filter of Redis 8 or the RedisBloom module (`CF.*`), Redisson's `RCuckooFilter`. Like a
/// Bloom filter it answers "maybe present" or "certainly absent", and unlike one it can delete an item and count how
/// often it was added.
///
/// Items go through the client's codec, as Redisson encodes them. Adding an item is not safe to repeat (the filter
/// keeps duplicates), so `insert` and `remove` are sent once, never retried.
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// let sessions = client.cuckoo_filter::<String>("active-sessions");
/// sessions.init(100_000).await?;
/// sessions.insert("s-1").await?;
/// assert!(sessions.contains("s-1").await?);
/// sessions.remove("s-1").await?;
/// # Ok(())
/// # }
/// ```
pub struct CuckooFilter<V, C: Codec> {
    key: Key,
    codec: C,
    _marker: PhantomData<fn() -> V>,
}

impl<V, C: Codec> Clone for CuckooFilter<V, C> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            codec: self.codec.clone(),
            _marker: PhantomData,
        }
    }
}

impl<V, C: Codec> fmt::Debug for CuckooFilter<V, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, OBJECT)
    }
}

impl<V, C: Codec> HasKey for CuckooFilter<V, C> {
    fn key(&self) -> &Key {
        &self.key
    }
}

/// What [`CuckooFilter::info`] reports, Redisson's `CuckooFilterInfo`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CuckooFilterInfo {
    /// The memory it uses, in bytes.
    pub size: u64,
    /// The number of buckets.
    pub buckets: u64,
    /// The number of sub-filters.
    pub filters: u64,
    /// The items inserted.
    pub items_inserted: u64,
    /// The items deleted.
    pub items_deleted: u64,
    /// Items per bucket.
    pub bucket_size: u64,
    /// How much each new sub-filter grows.
    pub expansion: u64,
    /// How often an insert swaps items before the filter grows.
    pub max_iterations: u64,
}

impl<V, C: Codec> CuckooFilter<V, C> {
    pub(crate) fn new(key: Key, codec: C) -> Self {
        Self {
            key,
            codec,
            _marker: PhantomData,
        }
    }

    fn cmd(&self, name: &str) -> redis::Cmd {
        self.key.key_cmd(name)
    }

    fn encode<Q: Serialize + ?Sized>(&self, item: &Q) -> Result<Bytes> {
        self.codec.encode(item)
    }

    /// Creates the filter for `capacity` items (`CF.RESERVE`), Redisson's `init`. Options: [`InitCuckoo::bucket_size`],
    /// [`InitCuckoo::max_iterations`], [`InitCuckoo::expansion`].
    pub fn init(&self, capacity: u64) -> InitCuckoo<'_, V, C> {
        InitCuckoo {
            filter: self,
            capacity,
            bucket_size: None,
            max_iterations: None,
            expansion: None,
        }
    }

    /// Adds `item` (`CF.ADD`, sent once), creating the filter with defaults when it is missing. Redisson's `add`.
    #[doc(alias = "add")]
    pub async fn insert<Q>(&self, item: &Q) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        let mut cmd = self.cmd("CF.ADD");
        cmd.arg(self.encode(item)?.as_ref());
        let added: i64 = send(&self.key, cmd, Via::Once, OBJECT).await?;
        Ok(added == 1)
    }

    /// Adds `item` only when it is not in the filter yet (`CF.ADDNX`); `true` when it was added. Redisson's
    /// `addIfAbsent`.
    #[doc(alias = "addIfAbsent")]
    pub async fn try_insert<Q>(&self, item: &Q) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        let mut cmd = self.cmd("CF.ADDNX");
        cmd.arg(self.encode(item)?.as_ref());
        let added: i64 = send(&self.key, cmd, Via::Write, OBJECT).await?;
        Ok(added == 1)
    }

    /// Adds every item (`CF.INSERT`, sent once); for each, whether it was added. Options: [`InsertMany::capacity`],
    /// [`InsertMany::no_create`], and [`InsertMany::if_absent`] for `CF.INSERTNX`. Redisson's `add(args)` and
    /// `addIfAbsent(args)`.
    pub fn insert_many<'a, Q>(&self, items: impl IntoIterator<Item = &'a Q>) -> InsertMany<'_, V, C>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + 'a,
    {
        InsertMany {
            filter: self,
            items: items.into_iter().map(|i| self.encode(i)).collect(),
            capacity: None,
            no_create: false,
            if_absent: false,
        }
    }

    /// Whether `item` may be in the filter (`CF.EXISTS`); `false` is certain. Redisson's `exists`.
    #[doc(alias = "exists")]
    pub async fn contains<Q>(&self, item: &Q) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        let mut cmd = self.cmd("CF.EXISTS");
        cmd.arg(self.encode(item)?.as_ref());
        let found: i64 = send(&self.key, cmd, Via::Read, OBJECT).await?;
        Ok(found == 1)
    }

    /// For each item, whether it may be in the filter (`CF.MEXISTS`). Redisson's `exists(Collection)`. An empty input
    /// sends nothing.
    #[doc(alias = "exists")]
    pub async fn contains_many<'a, Q>(
        &self,
        items: impl IntoIterator<Item = &'a Q>,
    ) -> Result<std::vec::Vec<bool>>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + 'a,
    {
        let mut cmd = self.cmd("CF.MEXISTS");
        let mut any = false;
        for item in items {
            cmd.arg(self.encode(item)?.as_ref());
            any = true;
        }
        if !any {
            return Ok(std::vec::Vec::new());
        }
        let reply: Value = send(&self.key, cmd, Via::Read, OBJECT).await?;
        bools(&reply)
    }

    /// Deletes one occurrence of `item` (`CF.DEL`, sent once); `true` when one was found. Redisson's `remove`.
    pub async fn remove<Q>(&self, item: &Q) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        let mut cmd = self.cmd("CF.DEL");
        cmd.arg(self.encode(item)?.as_ref());
        let removed: i64 = send(&self.key, cmd, Via::Once, OBJECT).await?;
        Ok(removed == 1)
    }

    /// How often `item` may have been added (`CF.COUNT`), an estimate. Redisson's `count`.
    pub async fn count<Q>(&self, item: &Q) -> Result<u64>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        let mut cmd = self.cmd("CF.COUNT");
        cmd.arg(self.encode(item)?.as_ref());
        let count: i64 = send(&self.key, cmd, Via::Read, OBJECT).await?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    /// The filter's settings and usage (`CF.INFO`), Redisson's `getInfo`.
    #[doc(alias = "getInfo")]
    pub async fn info(&self) -> Result<CuckooFilterInfo> {
        let reply: Value = send(&self.key, self.cmd("CF.INFO"), Via::Read, OBJECT).await?;
        let f = fields(&reply);
        Ok(CuckooFilterInfo {
            size: field_u64(&f, "Size"),
            buckets: field_u64(&f, "Number of buckets"),
            filters: field_u64(&f, "Number of filters"),
            items_inserted: field_u64(&f, "Number of items inserted"),
            items_deleted: field_u64(&f, "Number of items deleted"),
            bucket_size: field_u64(&f, "Bucket size"),
            expansion: field_u64(&f, "Expansion rate"),
            max_iterations: field_u64(&f, "Max iterations"),
        })
    }
}

/// A pending [`CuckooFilter::init`].
#[must_use = "an init does nothing until it is awaited"]
pub struct InitCuckoo<'a, V, C: Codec> {
    filter: &'a CuckooFilter<V, C>,
    capacity: u64,
    bucket_size: Option<u64>,
    max_iterations: Option<u64>,
    expansion: Option<u64>,
}

impl<V, C: Codec> InitCuckoo<'_, V, C> {
    /// Items per bucket (`BUCKETSIZE`).
    pub fn bucket_size(mut self, size: u64) -> Self {
        self.bucket_size = Some(size);
        self
    }

    /// Swaps before the filter grows (`MAXITERATIONS`).
    pub fn max_iterations(mut self, iterations: u64) -> Self {
        self.max_iterations = Some(iterations);
        self
    }

    /// How much each new sub-filter grows (`EXPANSION`).
    pub fn expansion(mut self, expansion: u64) -> Self {
        self.expansion = Some(expansion);
        self
    }
}

impl<'a, V: 'a, C: Codec> IntoFuture for InitCuckoo<'a, V, C> {
    type Output = Result<()>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let mut cmd = self.filter.cmd("CF.RESERVE");
            cmd.arg(self.capacity);
            if let Some(size) = self.bucket_size {
                cmd.arg("BUCKETSIZE").arg(size);
            }
            if let Some(iterations) = self.max_iterations {
                cmd.arg("MAXITERATIONS").arg(iterations);
            }
            if let Some(expansion) = self.expansion {
                cmd.arg("EXPANSION").arg(expansion);
            }
            let _: Value = send(&self.filter.key, cmd, Via::Write, OBJECT).await?;
            Ok(())
        })
    }
}

/// A pending [`CuckooFilter::insert_many`]; resolves to whether each item was added.
#[must_use = "an insert does nothing until it is awaited"]
pub struct InsertMany<'a, V, C: Codec> {
    filter: &'a CuckooFilter<V, C>,
    items: Result<std::vec::Vec<Bytes>>,
    capacity: Option<u64>,
    no_create: bool,
    if_absent: bool,
}

impl<V, C: Codec> InsertMany<'_, V, C> {
    /// The capacity of a filter this call creates (`CAPACITY`).
    pub fn capacity(mut self, capacity: u64) -> Self {
        self.capacity = Some(capacity);
        self
    }

    /// Fails instead of creating a missing filter (`NOCREATE`).
    pub fn no_create(mut self) -> Self {
        self.no_create = true;
        self
    }

    /// Adds only the items not in the filter yet (`CF.INSERTNX`), Redisson's `addIfAbsent(args)`.
    #[doc(alias = "addIfAbsent")]
    pub fn if_absent(mut self) -> Self {
        self.if_absent = true;
        self
    }
}

impl<'a, V: 'a, C: Codec> IntoFuture for InsertMany<'a, V, C> {
    type Output = Result<std::vec::Vec<bool>>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let items = self.items?;
            if items.is_empty() {
                return Ok(std::vec::Vec::new());
            }
            let mut cmd = self.filter.cmd(if self.if_absent {
                "CF.INSERTNX"
            } else {
                "CF.INSERT"
            });
            if let Some(capacity) = self.capacity {
                cmd.arg("CAPACITY").arg(capacity);
            }
            if self.no_create {
                cmd.arg("NOCREATE");
            }
            cmd.arg("ITEMS");
            for item in &items {
                cmd.arg(item.as_ref());
            }
            let via = if self.if_absent {
                Via::Write
            } else {
                Via::Once
            };
            let reply: Value = send(&self.filter.key, cmd, via, OBJECT).await?;
            // CF.INSERTNX answers -1 for a full filter, which is not an insert.
            Ok(crate::reply::array(&reply)
                .iter()
                .map(|item| crate::reply::number(item).unwrap_or(0) == 1)
                .collect())
        })
    }
}
