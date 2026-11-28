//! [`TopK`], Redisson's `RTopK`: the most frequent items of a stream, in Redis 8 (`TOPK.*`).

use super::{bools, counts, field_f64, field_u64, fields, send, Via};
use crate::codec::Codec;
use crate::error::{Error, Result};
use crate::object::{HasKey, Key};
use bytes::Bytes;
use redis::Value;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::borrow::Borrow;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;

const OBJECT: &str = "TopK";

/// **Experimental.** The `k` most frequent items seen, estimated with a HeavyKeeper sketch of Redis 8 or the RedisBloom
/// module (`TOPK.*`), Redisson's `RTopK`.
///
/// Items go through the client's codec. Adding and incrementing count up, so they are sent once, never retried.
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// let pages = client.top_k::<String>("popular-pages");
/// pages.init(10).await?;
/// pages.insert("/home").await?;
/// let top: Vec<(String, u64)> = pages.list_with_count().await?;
/// # Ok(())
/// # }
/// ```
pub struct TopK<V, C: Codec> {
    key: Key,
    codec: C,
    _marker: PhantomData<fn() -> V>,
}

impl<V, C: Codec> Clone for TopK<V, C> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            codec: self.codec.clone(),
            _marker: PhantomData,
        }
    }
}

impl<V, C: Codec> fmt::Debug for TopK<V, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, OBJECT)
    }
}

impl<V, C: Codec> HasKey for TopK<V, C> {
    fn key(&self) -> &Key {
        &self.key
    }
}

/// What [`TopK::info`] reports, Redisson's `TopKInfo`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct TopKInfo {
    /// How many items it keeps.
    pub k: u64,
    /// The counters per row of the sketch.
    pub width: u64,
    /// The rows of the sketch.
    pub depth: u64,
    /// How fast a counter decays when another item hits it.
    pub decay: f64,
}

impl<V, C: Codec> TopK<V, C> {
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

    /// Creates the sketch for the `k` most frequent items (`TOPK.RESERVE`), Redisson's `init`. Options:
    /// [`InitTopK::width`], [`InitTopK::depth`], [`InitTopK::decay`]; setting any sends all three, with Redisson's
    /// defaults (8, 7, 0.9) for the others.
    pub fn init(&self, k: u64) -> InitTopK<'_, V, C> {
        InitTopK {
            top: self,
            k,
            width: None,
            depth: None,
            decay: None,
        }
    }
}

impl<V, C> TopK<V, C>
where
    V: Serialize + DeserializeOwned + Send + Sync,
    C: Codec,
{
    fn item(&self, value: &Value) -> Result<Option<V>> {
        match value {
            Value::Nil => Ok(None),
            Value::ServerError(e) => Err(Error::Redis(format!("{e:?}"))),
            other => crate::reply::bytes(other)
                .map(|b| self.codec.decode(&b))
                .transpose(),
        }
    }

    fn items(&self, value: &Value) -> Result<std::vec::Vec<Option<V>>> {
        crate::reply::array(value)
            .iter()
            .map(|v| self.item(v))
            .collect()
    }

    fn encode_all<'a, Q>(
        &self,
        items: impl IntoIterator<Item = &'a Q>,
    ) -> Result<std::vec::Vec<Bytes>>
    where
        Q: Serialize + ?Sized + 'a,
    {
        items.into_iter().map(|i| self.codec.encode(i)).collect()
    }

    /// Counts `item` once (`TOPK.ADD`, sent once); the item it pushed out of the top `k`, if any. Redisson's `add`.
    #[doc(alias = "add")]
    pub async fn insert<Q>(&self, item: &Q) -> Result<Option<V>>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        Ok(self
            .insert_many(std::iter::once(item))
            .await?
            .into_iter()
            .next()
            .flatten())
    }

    /// Counts every item once (`TOPK.ADD`, sent once); for each, the item it pushed out, if any. Redisson's
    /// `add(List)`. An empty input sends nothing.
    #[doc(alias = "add")]
    pub async fn insert_many<'a, Q>(
        &self,
        items: impl IntoIterator<Item = &'a Q>,
    ) -> Result<std::vec::Vec<Option<V>>>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + 'a,
    {
        let encoded = self.encode_all(items)?;
        if encoded.is_empty() {
            return Ok(std::vec::Vec::new());
        }
        let mut cmd = self.cmd("TOPK.ADD");
        for item in &encoded {
            cmd.arg(item.as_ref());
        }
        let reply: Value = send(&self.key, cmd, Via::Once, OBJECT).await?;
        self.items(&reply)
    }

    /// Counts `item` `by` times (`TOPK.INCRBY`, sent once); the item it pushed out, if any. Redisson's `incrementBy`.
    #[doc(alias = "incrementBy")]
    pub async fn incr_by<Q>(&self, item: &Q, by: u64) -> Result<Option<V>>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        Ok(self
            .incr_by_many(std::iter::once((item, by)))
            .await?
            .into_iter()
            .next()
            .flatten())
    }

    /// Counts each item its number of times (`TOPK.INCRBY`, sent once); for each, the item it pushed out. Redisson's
    /// `incrementBy(Map)`. An empty input sends nothing.
    #[doc(alias = "incrementBy")]
    pub async fn incr_by_many<'a, Q>(
        &self,
        items: impl IntoIterator<Item = (&'a Q, u64)>,
    ) -> Result<std::vec::Vec<Option<V>>>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + 'a,
    {
        let mut cmd = self.cmd("TOPK.INCRBY");
        let mut any = false;
        for (item, by) in items {
            cmd.arg(self.codec.encode(item)?.as_ref()).arg(by);
            any = true;
        }
        if !any {
            return Ok(std::vec::Vec::new());
        }
        let reply: Value = send(&self.key, cmd, Via::Once, OBJECT).await?;
        self.items(&reply)
    }

    /// Whether `item` is in the top `k` (`TOPK.QUERY`), Redisson's `contains`.
    pub async fn contains<Q>(&self, item: &Q) -> Result<bool>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        Ok(self
            .contains_many(std::iter::once(item))
            .await?
            .first()
            .copied()
            .unwrap_or(false))
    }

    /// For each item, whether it is in the top `k` (`TOPK.QUERY`). An empty input sends nothing.
    pub async fn contains_many<'a, Q>(
        &self,
        items: impl IntoIterator<Item = &'a Q>,
    ) -> Result<std::vec::Vec<bool>>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + 'a,
    {
        let encoded = self.encode_all(items)?;
        if encoded.is_empty() {
            return Ok(std::vec::Vec::new());
        }
        let mut cmd = self.cmd("TOPK.QUERY");
        for item in &encoded {
            cmd.arg(item.as_ref());
        }
        let reply: Value = send(&self.key, cmd, Via::Read, OBJECT).await?;
        bools(&reply)
    }

    /// The estimated count of `item` (`TOPK.COUNT`), Redisson's `count`.
    pub async fn count<Q>(&self, item: &Q) -> Result<u64>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        Ok(self
            .count_many(std::iter::once(item))
            .await?
            .first()
            .copied()
            .unwrap_or(0))
    }

    /// The estimated count of each item (`TOPK.COUNT`). An empty input sends nothing.
    pub async fn count_many<'a, Q>(
        &self,
        items: impl IntoIterator<Item = &'a Q>,
    ) -> Result<std::vec::Vec<u64>>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + 'a,
    {
        let encoded = self.encode_all(items)?;
        if encoded.is_empty() {
            return Ok(std::vec::Vec::new());
        }
        let mut cmd = self.cmd("TOPK.COUNT");
        for item in &encoded {
            cmd.arg(item.as_ref());
        }
        let reply: Value = send(&self.key, cmd, Via::Read, OBJECT).await?;
        counts(&reply)
    }

    /// The top items, most frequent first (`TOPK.LIST`), Redisson's `list`.
    pub async fn list(&self) -> Result<std::vec::Vec<V>> {
        let reply: Value = send(&self.key, self.cmd("TOPK.LIST"), Via::Read, OBJECT).await?;
        Ok(self.items(&reply)?.into_iter().flatten().collect())
    }

    /// The top items with their counts, most frequent first (`TOPK.LIST … WITHCOUNT`), Redisson's `listWithCount`.
    #[doc(alias = "listWithCount")]
    pub async fn list_with_count(&self) -> Result<std::vec::Vec<(V, u64)>> {
        let mut cmd = self.cmd("TOPK.LIST");
        cmd.arg("WITHCOUNT");
        let reply: Value = send(&self.key, cmd, Via::Read, OBJECT).await?;
        let mut out = std::vec::Vec::new();
        for pair in crate::reply::array(&reply).chunks(2) {
            if let [item, count] = pair {
                if let Some(item) = self.item(item)? {
                    let count = crate::reply::number(count)
                        .and_then(|n| u64::try_from(n).ok())
                        .unwrap_or(0);
                    out.push((item, count));
                }
            }
        }
        Ok(out)
    }

    /// The sketch's settings (`TOPK.INFO`), Redisson's `getInfo`.
    #[doc(alias = "getInfo")]
    pub async fn info(&self) -> Result<TopKInfo> {
        let reply: Value = send(&self.key, self.cmd("TOPK.INFO"), Via::Read, OBJECT).await?;
        let f = fields(&reply);
        Ok(TopKInfo {
            k: field_u64(&f, "k"),
            width: field_u64(&f, "width"),
            depth: field_u64(&f, "depth"),
            decay: field_f64(&f, "decay"),
        })
    }
}

/// A pending [`TopK::init`].
#[must_use = "an init does nothing until it is awaited"]
pub struct InitTopK<'a, V, C: Codec> {
    top: &'a TopK<V, C>,
    k: u64,
    width: Option<u64>,
    depth: Option<u64>,
    decay: Option<f64>,
}

impl<V, C: Codec> InitTopK<'_, V, C> {
    /// Counters per row of the sketch (Redisson's default 8).
    pub fn width(mut self, width: u64) -> Self {
        self.width = Some(width);
        self
    }

    /// Rows of the sketch (Redisson's default 7).
    pub fn depth(mut self, depth: u64) -> Self {
        self.depth = Some(depth);
        self
    }

    /// How fast counters decay (Redisson's default 0.9).
    pub fn decay(mut self, decay: f64) -> Self {
        self.decay = Some(decay);
        self
    }
}

impl<'a, V: 'a, C: Codec> IntoFuture for InitTopK<'a, V, C> {
    type Output = Result<()>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let mut cmd = self.top.cmd("TOPK.RESERVE");
            cmd.arg(self.k);
            if self.width.is_some() || self.depth.is_some() || self.decay.is_some() {
                cmd.arg(self.width.unwrap_or(8))
                    .arg(self.depth.unwrap_or(7))
                    .arg(self.decay.unwrap_or(0.9));
            }
            let _: Value = send(&self.top.key, cmd, Via::Write, OBJECT).await?;
            Ok(())
        })
    }
}
