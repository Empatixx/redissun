//! [`BloomFilterNative`], Redisson's `RBloomFilterNative`: a scalable Bloom filter of Redis 8 (`BF.*`).

use super::{bools, field, field_u64, fields, send, Via};
use crate::error::{Error, Result};
use crate::object::{HasKey, Key};
use bytes::Bytes;
use redis::Value;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::pin::Pin;

const OBJECT: &str = "BloomFilterNative";

/// **Experimental.** A scalable Bloom filter of Redis 8 or the RedisBloom module (`BF.*`), Redisson's
/// `RBloomFilterNative`.
///
/// Items are bytes: a `&str`, a `String` or a `&[u8]`, sent as they are, as Redisson sends its elements through
/// `StringCodec`, so both clients see the same items. Without a filter, the first insert creates one with the
/// server's defaults; [`init`](BloomFilterNative::init) sets the error rate and capacity first.
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// let seen = client.bloom_filter_native("seen-urls");
/// seen.init(0.001, 1_000_000).await?;
/// seen.insert("https://example.com").await?;
/// assert!(seen.contains("https://example.com").await?);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct BloomFilterNative {
    key: Key,
}

impl fmt::Debug for BloomFilterNative {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, OBJECT)
    }
}

impl HasKey for BloomFilterNative {
    fn key(&self) -> &Key {
        &self.key
    }
}

/// What [`BloomFilterNative::info`] reports, Redisson's `BloomFilterInfo`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct BloomFilterInfo {
    /// How many items the filter holds before it scales (or refuses more).
    pub capacity: u64,
    /// The memory it uses, in bytes.
    pub size: u64,
    /// The number of sub-filters.
    pub filters: u64,
    /// The items inserted.
    pub items: u64,
    /// How much each new sub-filter grows; `None` for a non-scaling filter.
    pub expansion: Option<u64>,
}

/// One field of [`BloomFilterNative::info_field`], Redisson's `BloomFilterInfoOption`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum BloomFilterInfoField {
    /// `CAPACITY`.
    Capacity,
    /// `SIZE`.
    Size,
    /// `FILTERS`.
    Filters,
    /// `ITEMS`.
    Items,
    /// `EXPANSION`.
    Expansion,
}

impl BloomFilterInfoField {
    fn keyword(self) -> &'static str {
        match self {
            BloomFilterInfoField::Capacity => "CAPACITY",
            BloomFilterInfoField::Size => "SIZE",
            BloomFilterInfoField::Filters => "FILTERS",
            BloomFilterInfoField::Items => "ITEMS",
            BloomFilterInfoField::Expansion => "EXPANSION",
        }
    }
}

fn check_error_rate(error_rate: f64) -> Result<()> {
    if error_rate > 0.0 && error_rate < 1.0 {
        Ok(())
    } else {
        Err(Error::Config(
            "BloomFilter Native errorRate must be greater than 0 and less than 1".into(),
        ))
    }
}

fn check_capacity(capacity: u64) -> Result<()> {
    if capacity > 0 {
        Ok(())
    } else {
        Err(Error::Config(
            "BloomFilter Native capacity must be greater than 0".into(),
        ))
    }
}

impl BloomFilterNative {
    pub(crate) fn new(key: Key) -> Self {
        Self { key }
    }

    fn cmd(&self, name: &str) -> redis::Cmd {
        self.key.key_cmd(name)
    }

    /// Creates the filter with `error_rate` (between 0 and 1) and `capacity` (`BF.RESERVE`), Redisson's `init`.
    /// Options: [`Init::expansion`], [`Init::non_scaling`]. An existing filter is an error from the server.
    pub fn init(&self, error_rate: f64, capacity: u64) -> Init<'_> {
        Init {
            filter: self,
            error_rate,
            capacity,
            expansion: None,
            non_scaling: false,
        }
    }

    /// Adds `item` (`BF.ADD`); `true` when it was not in the filter yet. Redisson's `add`.
    #[doc(alias = "add")]
    pub async fn insert(&self, item: impl AsRef<[u8]>) -> Result<bool> {
        let mut cmd = self.cmd("BF.ADD");
        cmd.arg(item.as_ref());
        let added: i64 = send(&self.key, cmd, Via::Write, OBJECT).await?;
        Ok(added == 1)
    }

    /// Adds every item (`BF.MADD`); for each, whether it was new. Redisson's `add(Collection)`, which returns the
    /// new ones. An empty input sends nothing.
    #[doc(alias = "add")]
    pub async fn insert_many<I>(
        &self,
        items: impl IntoIterator<Item = I>,
    ) -> Result<std::vec::Vec<bool>>
    where
        I: AsRef<[u8]>,
    {
        let mut cmd = self.cmd("BF.MADD");
        let mut any = false;
        for item in items {
            cmd.arg(item.as_ref());
            any = true;
        }
        if !any {
            return Ok(std::vec::Vec::new());
        }
        let reply: Value = send(&self.key, cmd, Via::Write, OBJECT).await?;
        bools(&reply)
    }

    /// Adds every item, creating the filter with the given options when it does not exist (`BF.INSERT`), Redisson's
    /// `insert`. Options: [`Insert::capacity`], [`Insert::error_rate`], [`Insert::expansion`], [`Insert::no_create`],
    /// [`Insert::non_scaling`].
    pub fn insert_with<I>(&self, items: impl IntoIterator<Item = I>) -> Insert<'_>
    where
        I: AsRef<[u8]>,
    {
        Insert {
            filter: self,
            items: items
                .into_iter()
                .map(|i| Bytes::copy_from_slice(i.as_ref()))
                .collect(),
            capacity: None,
            error_rate: None,
            expansion: None,
            no_create: false,
            non_scaling: false,
        }
    }

    /// Whether `item` may be in the filter (`BF.EXISTS`); `false` is certain. Redisson's `exists`.
    #[doc(alias = "exists")]
    pub async fn contains(&self, item: impl AsRef<[u8]>) -> Result<bool> {
        let mut cmd = self.cmd("BF.EXISTS");
        cmd.arg(item.as_ref());
        let found: i64 = send(&self.key, cmd, Via::Read, OBJECT).await?;
        Ok(found == 1)
    }

    /// For each item, whether it may be in the filter (`BF.MEXISTS`). Redisson's `exists(Collection)`. An empty input
    /// sends nothing.
    #[doc(alias = "exists")]
    pub async fn contains_many<I>(
        &self,
        items: impl IntoIterator<Item = I>,
    ) -> Result<std::vec::Vec<bool>>
    where
        I: AsRef<[u8]>,
    {
        let mut cmd = self.cmd("BF.MEXISTS");
        let mut any = false;
        for item in items {
            cmd.arg(item.as_ref());
            any = true;
        }
        if !any {
            return Ok(std::vec::Vec::new());
        }
        let reply: Value = send(&self.key, cmd, Via::Read, OBJECT).await?;
        bools(&reply)
    }

    /// The estimated number of items (`BF.CARD`), 0 for a missing filter. Redisson's `count`.
    #[doc(alias = "count")]
    pub async fn len(&self) -> Result<u64> {
        let count: i64 = send(&self.key, self.cmd("BF.CARD"), Via::Read, OBJECT).await?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    /// The filter's settings and usage (`BF.INFO`), Redisson's `getInfo`.
    #[doc(alias = "getInfo")]
    pub async fn info(&self) -> Result<BloomFilterInfo> {
        let reply: Value = send(&self.key, self.cmd("BF.INFO"), Via::Read, OBJECT).await?;
        let fields = fields(&reply);
        Ok(BloomFilterInfo {
            capacity: field_u64(&fields, "Capacity"),
            size: field_u64(&fields, "Size"),
            filters: field_u64(&fields, "Number of filters"),
            items: field_u64(&fields, "Number of items inserted"),
            expansion: field(&fields, "Expansion rate")
                .and_then(crate::reply::number)
                .and_then(|n| u64::try_from(n).ok()),
        })
    }

    /// One field of [`info`](BloomFilterNative::info) (`BF.INFO key FIELD`), Redisson's `getInfo(option)`; 0 when it
    /// has no value (the expansion of a non-scaling filter).
    #[doc(alias = "getInfo")]
    pub async fn info_field(&self, which: BloomFilterInfoField) -> Result<u64> {
        let mut cmd = self.cmd("BF.INFO");
        cmd.arg(which.keyword());
        let reply: Value = send(&self.key, cmd, Via::Read, OBJECT).await?;
        let value = match &reply {
            Value::Array(items) => items.first().cloned().unwrap_or(Value::Nil),
            other => other.clone(),
        };
        Ok(crate::reply::number(&value)
            .and_then(|n| u64::try_from(n).ok())
            .unwrap_or(0))
    }

    /// The chunk after `iterator` of the filter's dump (`BF.SCANDUMP`), Redisson's `scanDump`: the next iterator and
    /// the data, `(0, empty)` at the end. Start with 0.
    #[doc(alias = "scanDump")]
    pub async fn scan_dump(&self, iterator: u64) -> Result<(u64, Bytes)> {
        let mut cmd = self.cmd("BF.SCANDUMP");
        cmd.arg(iterator);
        let reply: Value = send(&self.key, cmd, Via::Read, OBJECT).await?;
        let items = crate::reply::array(&reply);
        let next = items
            .first()
            .and_then(crate::reply::number)
            .and_then(|n| u64::try_from(n).ok())
            .unwrap_or(0);
        let data = items
            .get(1)
            .and_then(crate::reply::bytes)
            .unwrap_or_default();
        Ok((next, data))
    }

    /// Restores a chunk from [`scan_dump`](BloomFilterNative::scan_dump) (`BF.LOADCHUNK`), Redisson's `loadChunk`.
    #[doc(alias = "loadChunk")]
    pub async fn load_chunk(&self, iterator: u64, data: &[u8]) -> Result<()> {
        let mut cmd = self.cmd("BF.LOADCHUNK");
        cmd.arg(iterator).arg(data);
        let _: Value = send(&self.key, cmd, Via::Write, OBJECT).await?;
        Ok(())
    }
}

/// A pending [`BloomFilterNative::init`].
#[must_use = "an init does nothing until it is awaited"]
pub struct Init<'a> {
    filter: &'a BloomFilterNative,
    error_rate: f64,
    capacity: u64,
    expansion: Option<u64>,
    non_scaling: bool,
}

impl Init<'_> {
    /// How much each new sub-filter grows (`EXPANSION`, more than 1).
    pub fn expansion(mut self, expansion: u64) -> Self {
        self.expansion = Some(expansion);
        self
    }

    /// The filter does not scale: inserts past the capacity fail (`NONSCALING`).
    pub fn non_scaling(mut self) -> Self {
        self.non_scaling = true;
        self
    }
}

impl<'a> IntoFuture for Init<'a> {
    type Output = Result<()>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            check_error_rate(self.error_rate)?;
            check_capacity(self.capacity)?;
            if self.expansion.is_some() && self.non_scaling {
                return Err(Error::Config(
                    "BloomFilter Native expansionRate and nonScaling are mutually exclusive".into(),
                ));
            }
            let mut cmd = self.filter.cmd("BF.RESERVE");
            cmd.arg(self.error_rate).arg(self.capacity);
            if let Some(expansion) = self.expansion {
                if expansion <= 1 {
                    return Err(Error::Config(
                        "BloomFilter Native expansionRate must be greater than 1".into(),
                    ));
                }
                cmd.arg("EXPANSION").arg(expansion);
            }
            if self.non_scaling {
                cmd.arg("NONSCALING");
            }
            let _: Value = send(&self.filter.key, cmd, Via::Write, OBJECT).await?;
            Ok(())
        })
    }
}

/// A pending [`BloomFilterNative::insert_with`]; resolves to whether each item was new.
#[must_use = "an insert does nothing until it is awaited"]
pub struct Insert<'a> {
    filter: &'a BloomFilterNative,
    items: std::vec::Vec<Bytes>,
    capacity: Option<u64>,
    error_rate: Option<f64>,
    expansion: Option<u64>,
    no_create: bool,
    non_scaling: bool,
}

impl Insert<'_> {
    /// The capacity of a filter this call creates (`CAPACITY`).
    pub fn capacity(mut self, capacity: u64) -> Self {
        self.capacity = Some(capacity);
        self
    }

    /// The error rate of a filter this call creates (`ERROR`).
    pub fn error_rate(mut self, error_rate: f64) -> Self {
        self.error_rate = Some(error_rate);
        self
    }

    /// The expansion of a filter this call creates (`EXPANSION`).
    pub fn expansion(mut self, expansion: u64) -> Self {
        self.expansion = Some(expansion);
        self
    }

    /// Fails instead of creating a missing filter (`NOCREATE`).
    pub fn no_create(mut self) -> Self {
        self.no_create = true;
        self
    }

    /// A filter this call creates does not scale (`NONSCALING`).
    pub fn non_scaling(mut self) -> Self {
        self.non_scaling = true;
        self
    }
}

impl<'a> IntoFuture for Insert<'a> {
    type Output = Result<std::vec::Vec<bool>>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            if self.items.is_empty() {
                return Ok(std::vec::Vec::new());
            }
            if self.no_create && (self.capacity.is_some() || self.error_rate.is_some()) {
                return Err(Error::Config(
                    "BloomFilter Native noCreate and capacity/errorRate are mutually exclusive"
                        .into(),
                ));
            }
            let mut cmd = self.filter.cmd("BF.INSERT");
            if let Some(capacity) = self.capacity {
                check_capacity(capacity)?;
                cmd.arg("CAPACITY").arg(capacity);
            }
            if let Some(error_rate) = self.error_rate {
                check_error_rate(error_rate)?;
                cmd.arg("ERROR").arg(error_rate);
            }
            if let Some(expansion) = self.expansion {
                if expansion == 0 {
                    return Err(Error::Config(
                        "BloomFilter Native expansionRate must be greater than 0".into(),
                    ));
                }
                cmd.arg("EXPANSION").arg(expansion);
            }
            if self.no_create {
                cmd.arg("NOCREATE");
            }
            if self.non_scaling {
                cmd.arg("NONSCALING");
            }
            cmd.arg("ITEMS");
            for item in &self.items {
                cmd.arg(item.as_ref());
            }
            let reply: Value = send(&self.filter.key, cmd, Via::Write, OBJECT).await?;
            bools(&reply)
        })
    }
}
