//! [`CountMin`], Redisson's `RCountMin`: a Count-Min sketch of Redis 8 (`CMS.*`).

use super::{counts, field_u64, fields, send, Via};
use crate::codec::Codec;
use crate::error::{Error, Result};
use crate::object::{HasKey, Key};
use redis::Value;
use serde::Serialize;
use std::borrow::Borrow;
use std::fmt;
use std::marker::PhantomData;

const OBJECT: &str = "CountMin";

/// **Experimental.** A Count-Min sketch of Redis 8 or the RedisBloom module (`CMS.*`), Redisson's `RCountMin`: an
/// estimate of how often each item was seen, never below the true count.
///
/// Items go through the client's codec. Adding counts up, so it is sent once, never retried.
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// let hits = client.count_min::<String>("hits");
/// hits.init_by_dim(2000, 5).await?;
/// hits.add("/home").await?;
/// assert!(hits.count("/home").await? >= 1);
/// # Ok(())
/// # }
/// ```
pub struct CountMin<V, C: Codec> {
    key: Key,
    codec: C,
    _marker: PhantomData<fn() -> V>,
}

impl<V, C: Codec> Clone for CountMin<V, C> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            codec: self.codec.clone(),
            _marker: PhantomData,
        }
    }
}

impl<V, C: Codec> fmt::Debug for CountMin<V, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, OBJECT)
    }
}

impl<V, C: Codec> HasKey for CountMin<V, C> {
    fn key(&self) -> &Key {
        &self.key
    }
}

/// What [`CountMin::info`] reports, Redisson's `CountMinInfo`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CountMinInfo {
    /// Counters per row.
    pub width: u64,
    /// Rows.
    pub depth: u64,
    /// The total of all increments.
    pub count: u64,
}

impl<V, C: Codec> CountMin<V, C> {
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

    /// Creates the sketch with `width` counters in each of `depth` rows (`CMS.INITBYDIM`), Redisson's
    /// `init(CountMinInitArgs.dimensions(..))`.
    #[doc(alias = "init")]
    pub async fn init_by_dim(&self, width: u64, depth: u64) -> Result<()> {
        if width == 0 || depth == 0 {
            return Err(Error::Config(
                "CountMin width and depth must be greater than 0".into(),
            ));
        }
        let mut cmd = self.cmd("CMS.INITBYDIM");
        cmd.arg(width).arg(depth);
        let _: Value = send(&self.key, cmd, Via::Write, OBJECT).await?;
        Ok(())
    }

    /// Creates the sketch for an over-count of at most `error` (a fraction of the total) with probability
    /// `1 - probability` (`CMS.INITBYPROB`), Redisson's `init(CountMinInitArgs.probability(..))`.
    #[doc(alias = "init")]
    pub async fn init_by_prob(&self, error: f64, probability: f64) -> Result<()> {
        // The module excludes both bounds.
        for (name, value) in [("error", error), ("probability", probability)] {
            if !(value > 0.0 && value < 1.0) {
                return Err(Error::Config(format!(
                    "CountMin {name} must be greater than 0 and less than 1"
                )));
            }
        }
        let mut cmd = self.cmd("CMS.INITBYPROB");
        cmd.arg(error).arg(probability);
        let _: Value = send(&self.key, cmd, Via::Write, OBJECT).await?;
        Ok(())
    }

    /// Counts `item` once (`CMS.INCRBY … 1`, sent once); its new estimate. Redisson's `add`.
    pub async fn add<Q>(&self, item: &Q) -> Result<u64>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        self.add_by(item, 1).await
    }

    /// Counts `item` `by` times (`CMS.INCRBY`, sent once); its new estimate. Redisson's `add(element, increment)`.
    pub async fn add_by<Q>(&self, item: &Q, by: u64) -> Result<u64>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized,
    {
        Ok(self
            .add_many(std::iter::once((item, by)))
            .await?
            .first()
            .copied()
            .unwrap_or(0))
    }

    /// Counts each item its number of times (`CMS.INCRBY`, sent once); the new estimates, in order. Redisson's
    /// `add(Map)`. An empty input sends nothing.
    pub async fn add_many<'a, Q>(
        &self,
        items: impl IntoIterator<Item = (&'a Q, u64)>,
    ) -> Result<std::vec::Vec<u64>>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + 'a,
    {
        let mut cmd = self.cmd("CMS.INCRBY");
        let mut any = false;
        for (item, by) in items {
            cmd.arg(self.codec.encode(item)?.as_ref()).arg(by);
            any = true;
        }
        if !any {
            return Ok(std::vec::Vec::new());
        }
        let reply: Value = send(&self.key, cmd, Via::Once, OBJECT).await?;
        counts(&reply)
    }

    /// The estimated count of `item` (`CMS.QUERY`), Redisson's `count`.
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

    /// The estimated count of each item (`CMS.QUERY`), in order. Redisson's `count(Collection)`. An empty input sends
    /// nothing.
    pub async fn count_many<'a, Q>(
        &self,
        items: impl IntoIterator<Item = &'a Q>,
    ) -> Result<std::vec::Vec<u64>>
    where
        V: Borrow<Q>,
        Q: Serialize + ?Sized + 'a,
    {
        let mut cmd = self.cmd("CMS.QUERY");
        let mut any = false;
        for item in items {
            cmd.arg(self.codec.encode(item)?.as_ref());
            any = true;
        }
        if !any {
            return Ok(std::vec::Vec::new());
        }
        let reply: Value = send(&self.key, cmd, Via::Read, OBJECT).await?;
        counts(&reply)
    }

    /// Replaces this sketch with the sum of `sources` (`CMS.MERGE`), each multiplied by its weight when `weights` is
    /// given, Redisson's `mergeWith`. All sketches need the same width and depth; in a cluster they must share a hash
    /// slot. `weights` must have one entry per source.
    #[doc(alias = "mergeWith")]
    pub async fn merge_from(&self, sources: &[&str], weights: Option<&[u64]>) -> Result<()> {
        if sources.is_empty() {
            return Err(Error::Config("CMS.MERGE needs at least one source".into()));
        }
        if weights.is_some_and(|w| w.len() != sources.len()) {
            return Err(Error::Config(
                "CMS.MERGE needs one weight per source".into(),
            ));
        }
        let mut cmd = self.cmd("CMS.MERGE");
        cmd.arg(sources.len()).arg(sources);
        if let Some(weights) = weights {
            cmd.arg("WEIGHTS").arg(weights);
        }
        let _: Value = send(&self.key, cmd, Via::Write, OBJECT).await?;
        Ok(())
    }

    /// The sketch's size and total (`CMS.INFO`), Redisson's `getInfo`.
    #[doc(alias = "getInfo")]
    pub async fn info(&self) -> Result<CountMinInfo> {
        let reply: Value = send(&self.key, self.cmd("CMS.INFO"), Via::Read, OBJECT).await?;
        let f = fields(&reply);
        Ok(CountMinInfo {
            width: field_u64(&f, "width"),
            depth: field_u64(&f, "depth"),
            count: field_u64(&f, "count"),
        })
    }
}
