//! [`VectorSet`], Redisson's `RVectorSet`: the vector set type of Redis 8 (`VADD`, `VSIM`, …), a set of named vectors
//! searched by similarity.

use crate::error::{Error, Result};
use crate::object::{HasKey, Key};
use bytes::Bytes;
use futures::{stream, Stream, TryStreamExt};
use redis::Value;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::ops::Bound;
use std::pin::Pin;

const OBJECT: &str = "VectorSet";

fn unsupported(error: Error) -> Error {
    match &error {
        Error::Redis(message)
            if message.to_ascii_lowercase().contains("unknown command")
                || message
                    .to_ascii_lowercase()
                    .contains("unknown redis command") =>
        {
            Error::Unsupported(format!("{OBJECT} needs Redis 8.0 or newer"))
        }
        _ => error,
    }
}

/// A vector to add or to search with: 32-bit floats sent as one blob (`FP32`), or values sent one by one (`VALUES`).
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub enum Vector<'a> {
    /// `FP32 <little-endian blob>`.
    Fp32(&'a [f32]),
    /// `VALUES n v…`.
    Values(&'a [f64]),
}

impl<'a> From<&'a [f32]> for Vector<'a> {
    fn from(values: &'a [f32]) -> Self {
        Vector::Fp32(values)
    }
}

impl<'a, const N: usize> From<&'a [f32; N]> for Vector<'a> {
    fn from(values: &'a [f32; N]) -> Self {
        Vector::Fp32(values)
    }
}

impl<'a> From<&'a [f64]> for Vector<'a> {
    fn from(values: &'a [f64]) -> Self {
        Vector::Values(values)
    }
}

impl<'a, const N: usize> From<&'a [f64; N]> for Vector<'a> {
    fn from(values: &'a [f64; N]) -> Self {
        Vector::Values(values)
    }
}

impl Vector<'_> {
    fn args(&self, cmd: &mut redis::Cmd) {
        match self {
            Vector::Fp32(values) => {
                let blob: Vec<u8> = values.iter().flat_map(|f| f.to_le_bytes()).collect();
                cmd.arg("FP32").arg(blob);
            }
            Vector::Values(values) => {
                cmd.arg("VALUES").arg(values.len()).arg(*values);
            }
        }
    }
}

/// How the set stores its vectors, Redisson's `QuantizationType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Quantization {
    /// Full 32-bit floats (`NOQUANT`).
    NoQuant,
    /// 8-bit integers, the server's default (`Q8`).
    Q8,
    /// One bit per element (`BIN`).
    Bin,
}

impl Quantization {
    fn keyword(self) -> &'static str {
        match self {
            Quantization::NoQuant => "NOQUANT",
            Quantization::Q8 => "Q8",
            Quantization::Bin => "BIN",
        }
    }
}

/// What [`VectorSet::raw_vector`] returns: the stored form of a vector.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct RawVector {
    /// `int8`, `bin` or `f32`.
    pub quantization: String,
    /// The stored bytes.
    pub data: Bytes,
    /// The L2 norm the vector was normalized by.
    pub norm: f64,
    /// The quantization range, for `int8`.
    pub range: Option<f64>,
}

/// What [`VectorSet::info`] reports, Redisson's `VectorInfo`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct VectorInfo {
    /// `quant-type`: `int8` is [`Quantization::Q8`], `bin` [`Quantization::Bin`], `f32` [`Quantization::NoQuant`].
    pub quantization: Option<Quantization>,
    /// `vector-dim`.
    pub dimensions: u64,
    /// `size`.
    pub size: u64,
    /// `max-level`.
    pub max_level: u64,
    /// `vset-uid`.
    pub uid: u64,
    /// `hnsw-max-node-uid`.
    pub max_node_uid: u64,
    /// Every field as reported.
    pub raw: Vec<(String, String)>,
}

/// One result of [`VectorSet::similar_with_attributes`].
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct SimilarEntry {
    /// The element.
    pub element: String,
    /// Its similarity, 1 for identical.
    pub score: f64,
    /// Its attributes as JSON text, `None` without.
    pub attributes: Option<String>,
}

/// **Experimental.** A vector set of Redis 8 (`V*` commands), Redisson's `RVectorSet`: named vectors in an HNSW graph,
/// searched by cosine similarity, each with optional JSON attributes that searches can filter on.
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// use redissun::vector_set::Similar;
///
/// let words = client.vector_set("words");
/// words.add("cat", &[0.1f32, 0.9, 0.0]).await?;
/// words.add("dog", &[0.2f32, 0.8, 0.1]).await?;
/// let near = words.similar(&Similar::element("cat").count(5)).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct VectorSet {
    key: Key,
}

impl fmt::Debug for VectorSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.describe(f, OBJECT)
    }
}

impl HasKey for VectorSet {
    fn key(&self) -> &Key {
        &self.key
    }
}

fn number(value: &Value) -> Option<f64> {
    match value {
        Value::Double(d) => Some(*d),
        Value::Int(n) => Some(*n as f64),
        other => crate::reply::text(other)?.parse().ok(),
    }
}

impl VectorSet {
    pub(crate) fn new(key: Key) -> Self {
        Self { key }
    }

    fn cmd(&self, name: &str) -> redis::Cmd {
        self.key.key_cmd(name)
    }

    async fn read<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T> {
        self.key.read(cmd).await.map_err(unsupported)
    }

    async fn write<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T> {
        self.key.query(cmd).await.map_err(unsupported)
    }

    /// Adds `element` with `vector`, or replaces its vector (`VADD`); `true` when the element is new. Options:
    /// [`AddVector::reduce`], [`AddVector::cas`], [`AddVector::quantization`], [`AddVector::effort`],
    /// [`AddVector::attributes`], [`AddVector::max_connections`]. Redisson's `add`.
    pub fn add<'a>(&'a self, element: &str, vector: impl Into<Vector<'a>>) -> AddVector<'a> {
        AddVector {
            set: self,
            element: element.to_string(),
            vector: vector.into(),
            reduce: None,
            cas: false,
            quantization: None,
            effort: None,
            attributes: None,
            max_connections: None,
        }
    }

    /// The number of elements (`VCARD`), Redisson's `size`.
    #[doc(alias = "size")]
    pub async fn len(&self) -> Result<u64> {
        self.read(self.cmd("VCARD")).await
    }

    /// Whether the set has no elements.
    pub async fn is_empty(&self) -> Result<bool> {
        Ok(self.len().await? == 0)
    }

    /// The dimension of the vectors (`VDIM`), Redisson's `dimensions`.
    pub async fn dimensions(&self) -> Result<u64> {
        self.read(self.cmd("VDIM")).await
    }

    /// The vector of `element`, after quantization (`VEMB`); `None` for a missing element. Redisson's `getVector`.
    #[doc(alias = "getVector")]
    pub async fn vector(&self, element: &str) -> Result<Option<Vec<f64>>> {
        let mut cmd = self.cmd("VEMB");
        cmd.arg(element);
        let reply: Value = self.read(cmd).await?;
        Ok(match reply {
            Value::Nil => None,
            other => Some(
                crate::reply::array(&other)
                    .iter()
                    .filter_map(number)
                    .collect(),
            ),
        })
    }

    /// The stored form of the vector of `element` (`VEMB … RAW`), Redisson's `getRawVector`.
    #[doc(alias = "getRawVector")]
    pub async fn raw_vector(&self, element: &str) -> Result<Option<RawVector>> {
        let mut cmd = self.cmd("VEMB");
        cmd.arg(element).arg("RAW");
        let reply: Value = self.read(cmd).await?;
        let items = crate::reply::array(&reply);
        if items.is_empty() {
            return Ok(None);
        }
        Ok(Some(RawVector {
            quantization: items
                .first()
                .and_then(crate::reply::text)
                .unwrap_or_default(),
            data: items
                .get(1)
                .and_then(crate::reply::bytes)
                .unwrap_or_default(),
            norm: items.get(2).and_then(number).unwrap_or(0.0),
            range: items.get(3).and_then(number),
        }))
    }

    /// The JSON attributes of `element` (`VGETATTR`), `None` without any. Redisson's `getAttributes`.
    #[doc(alias = "getAttributes")]
    pub async fn attributes<T: DeserializeOwned>(&self, element: &str) -> Result<Option<T>> {
        let mut cmd = self.cmd("VGETATTR");
        cmd.arg(element);
        let raw: Option<Bytes> = self.read(cmd).await?;
        raw.map(|b| serde_json::from_slice(&b).map_err(|e| Error::Codec(e.to_string())))
            .transpose()
    }

    /// Replaces the JSON attributes of `element` (`VSETATTR`); `false` for a missing element. Redisson's
    /// `setAttributes`.
    #[doc(alias = "setAttributes")]
    pub async fn set_attributes<T: Serialize + ?Sized>(
        &self,
        element: &str,
        attributes: &T,
    ) -> Result<bool> {
        let json = serde_json::to_vec(attributes).map_err(|e| Error::Codec(e.to_string()))?;
        let mut cmd = self.cmd("VSETATTR");
        cmd.arg(element).arg(json);
        let set: i64 = self.write(cmd).await?;
        Ok(set == 1)
    }

    /// The set's settings (`VINFO`), Redisson's `getInfo`.
    #[doc(alias = "getInfo")]
    pub async fn info(&self) -> Result<VectorInfo> {
        let reply: Value = self.read(self.cmd("VINFO")).await?;
        let raw: Vec<(String, String)> = crate::reply::array(&reply)
            .chunks(2)
            .filter_map(|pair| match pair {
                [k, v] => Some((
                    crate::reply::text(k)?,
                    crate::reply::text(v).unwrap_or_default(),
                )),
                _ => None,
            })
            .collect();
        let get = |name: &str| {
            raw.iter()
                .find(|(k, _)| k == name)
                .and_then(|(_, v)| v.parse().ok())
                .unwrap_or(0)
        };
        Ok(VectorInfo {
            quantization: raw
                .iter()
                .find(|(k, _)| k == "quant-type")
                .and_then(|(_, v)| match v.as_str() {
                    "int8" => Some(Quantization::Q8),
                    "bin" => Some(Quantization::Bin),
                    "f32" => Some(Quantization::NoQuant),
                    _ => None,
                }),
            dimensions: get("vector-dim"),
            size: get("size"),
            max_level: get("max-level"),
            uid: get("vset-uid"),
            max_node_uid: get("hnsw-max-node-uid"),
            raw,
        })
    }

    /// The graph neighbours of `element`, one list per HNSW level (`VLINKS`), Redisson's `getNeighbors`.
    #[doc(alias = "getNeighbors")]
    pub async fn neighbors(&self, element: &str) -> Result<Vec<Vec<String>>> {
        let mut cmd = self.cmd("VLINKS");
        cmd.arg(element);
        let reply: Value = self.read(cmd).await?;
        Ok(crate::reply::array(&reply)
            .iter()
            .map(|level| {
                crate::reply::array(level)
                    .iter()
                    .filter_map(crate::reply::text)
                    .collect()
            })
            .collect())
    }

    /// The graph neighbours with their similarity, one list per level (`VLINKS … WITHSCORES`), Redisson's
    /// `getNeighborEntries`.
    #[doc(alias = "getNeighborEntries")]
    pub async fn neighbors_with_scores(&self, element: &str) -> Result<Vec<Vec<(String, f64)>>> {
        let mut cmd = self.cmd("VLINKS");
        cmd.arg(element).arg("WITHSCORES");
        let reply: Value = self.read(cmd).await?;
        Ok(crate::reply::array(&reply)
            .iter()
            .map(|level| match level {
                Value::Map(entries) => entries
                    .iter()
                    .filter_map(|(k, v)| Some((crate::reply::text(k)?, number(v)?)))
                    .collect(),
                other => crate::reply::array(other)
                    .chunks(2)
                    .filter_map(|pair| match pair {
                        [e, s] => Some((crate::reply::text(e)?, number(s)?)),
                        _ => None,
                    })
                    .collect(),
            })
            .collect())
    }

    /// A random element (`VRANDMEMBER`), Redisson's `random()`.
    pub async fn random(&self) -> Result<Option<String>> {
        self.read(self.cmd("VRANDMEMBER")).await
    }

    /// `count` random elements, without repeats (`VRANDMEMBER … count`), Redisson's `random(count)`.
    pub async fn random_many(&self, count: usize) -> Result<Vec<String>> {
        let mut cmd = self.cmd("VRANDMEMBER");
        cmd.arg(count);
        self.read(cmd).await
    }

    /// Removes `element` (`VREM`); whether it was there. Redisson's `remove`.
    pub async fn remove(&self, element: &str) -> Result<bool> {
        let mut cmd = self.cmd("VREM");
        cmd.arg(element);
        let removed: i64 = self.write(cmd).await?;
        Ok(removed == 1)
    }

    /// Whether `element` is in the set (`VISMEMBER`), Redisson's `contains`.
    pub async fn contains(&self, element: &str) -> Result<bool> {
        let mut cmd = self.cmd("VISMEMBER");
        cmd.arg(element);
        let found: i64 = self.read(cmd).await?;
        Ok(found == 1)
    }

    /// The elements between `start` and `end` in lexicographic order (`VRANGE`), at most `count`, Redisson's
    /// `range`.
    pub async fn range(
        &self,
        start: Bound<&str>,
        end: Bound<&str>,
        count: Option<usize>,
    ) -> Result<Vec<String>> {
        let bound = |b: Bound<&str>, open: &str| match b {
            Bound::Included(e) => format!("[{e}"),
            Bound::Excluded(e) => format!("({e}"),
            Bound::Unbounded => open.to_string(),
        };
        let mut cmd = self.cmd("VRANGE");
        cmd.arg(bound(start, "-")).arg(bound(end, "+"));
        if let Some(count) = count {
            cmd.arg(count);
        }
        self.read(cmd).await
    }

    /// Every element in lexicographic order, read with `VRANGE` 10 at a time, Redisson's `iterator`.
    pub fn iter(&self) -> impl Stream<Item = Result<String>> + '_ {
        stream::try_unfold(Some(None::<String>), move |state| async move {
            let Some(last) = state else {
                return Ok::<_, Error>(None);
            };
            let start = match &last {
                None => Bound::Unbounded,
                Some(last) => Bound::Excluded(last.as_str()),
            };
            let page = self.range(start, Bound::Unbounded, Some(10)).await?;
            if page.is_empty() {
                return Ok(None);
            }
            let next = (page.len() == 10).then(|| page.last().cloned());
            Ok(Some((stream::iter(page.into_iter().map(Ok)), next)))
        })
        .try_flatten()
    }

    fn similar_cmd(&self, query: &Similar<'_>, scores: bool, attributes: bool) -> redis::Cmd {
        let mut cmd = self.cmd("VSIM");
        match &query.target {
            Target::Element(element) => {
                cmd.arg("ELE").arg(element);
            }
            Target::Vector(vector) => vector.args(&mut cmd),
        }
        if scores {
            cmd.arg("WITHSCORES");
        }
        if attributes {
            cmd.arg("WITHATTRIBS");
        }
        if let Some(count) = query.count {
            cmd.arg("COUNT").arg(count);
        }
        if let Some(epsilon) = query.epsilon {
            cmd.arg("EPSILON").arg(epsilon);
        }
        if let Some(effort) = query.effort {
            cmd.arg("EF").arg(effort);
        }
        if let Some(filter) = &query.filter {
            cmd.arg("FILTER").arg(filter);
        }
        if let Some(effort) = query.filter_effort {
            cmd.arg("FILTER-EF").arg(effort);
        }
        if query.linear_scan {
            cmd.arg("TRUTH");
        }
        if query.main_thread {
            cmd.arg("NOTHREAD");
        }
        cmd
    }

    /// The elements most similar to the query, most similar first (`VSIM`), Redisson's `getSimilar`.
    #[doc(alias = "getSimilar")]
    pub async fn similar(&self, query: &Similar<'_>) -> Result<Vec<String>> {
        self.read(self.similar_cmd(query, false, false)).await
    }

    /// [`similar`](VectorSet::similar) with each element's similarity (`VSIM … WITHSCORES`), Redisson's
    /// `getSimilarEntries`.
    #[doc(alias = "getSimilarEntries")]
    pub async fn similar_with_scores(&self, query: &Similar<'_>) -> Result<Vec<(String, f64)>> {
        let reply: Value = self.read(self.similar_cmd(query, true, false)).await?;
        Ok(match &reply {
            Value::Map(entries) => entries
                .iter()
                .filter_map(|(k, v)| Some((crate::reply::text(k)?, number(v)?)))
                .collect(),
            other => crate::reply::array(other)
                .chunks(2)
                .filter_map(|pair| match pair {
                    [e, s] => Some((crate::reply::text(e)?, number(s)?)),
                    _ => None,
                })
                .collect(),
        })
    }

    /// [`similar`](VectorSet::similar) with similarities and attributes (`VSIM … WITHSCORES WITHATTRIBS`),
    /// Redisson's `getSimilarEntriesWithAttributes`.
    #[doc(alias = "getSimilarEntriesWithAttributes")]
    pub async fn similar_with_attributes(&self, query: &Similar<'_>) -> Result<Vec<SimilarEntry>> {
        let reply: Value = self.read(self.similar_cmd(query, true, true)).await?;
        Ok(crate::reply::array(&reply)
            .chunks(3)
            .filter_map(|triple| match triple {
                [e, s, a] => Some(SimilarEntry {
                    element: crate::reply::text(e)?,
                    score: number(s)?,
                    attributes: crate::reply::text(a),
                }),
                _ => None,
            })
            .collect())
    }
}

/// A pending [`VectorSet::add`]; resolves to whether the element is new.
#[must_use = "an add does nothing until it is awaited"]
pub struct AddVector<'a> {
    set: &'a VectorSet,
    element: String,
    vector: Vector<'a>,
    reduce: Option<u64>,
    cas: bool,
    quantization: Option<Quantization>,
    effort: Option<u64>,
    attributes: Option<Result<Vec<u8>>>,
    max_connections: Option<u64>,
}

impl AddVector<'_> {
    /// Projects the vector down to `dim` dimensions (`REDUCE`).
    pub fn reduce(mut self, dim: u64) -> Self {
        self.reduce = Some(dim);
        self
    }

    /// Finds the neighbours in a background thread, checking and setting at the end (`CAS`).
    pub fn cas(mut self) -> Self {
        self.cas = true;
        self
    }

    /// How the set stores its vectors, chosen when the set is created (`NOQUANT`, `Q8`, `BIN`).
    pub fn quantization(mut self, quantization: Quantization) -> Self {
        self.quantization = Some(quantization);
        self
    }

    /// The search effort while inserting (`EF`).
    pub fn effort(mut self, effort: u64) -> Self {
        self.effort = Some(effort);
        self
    }

    /// JSON attributes of the element (`SETATTR`).
    pub fn attributes<T: Serialize + ?Sized>(mut self, attributes: &T) -> Self {
        self.attributes =
            Some(serde_json::to_vec(attributes).map_err(|e| Error::Codec(e.to_string())));
        self
    }

    /// The graph's connections per node, chosen when the set is created (`M`).
    pub fn max_connections(mut self, m: u64) -> Self {
        self.max_connections = Some(m);
        self
    }
}

impl<'a> IntoFuture for AddVector<'a> {
    type Output = Result<bool>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let mut cmd = self.set.cmd("VADD");
            if let Some(dim) = self.reduce {
                cmd.arg("REDUCE").arg(dim);
            }
            self.vector.args(&mut cmd);
            cmd.arg(&self.element);
            if self.cas {
                cmd.arg("CAS");
            }
            if let Some(quantization) = self.quantization {
                cmd.arg(quantization.keyword());
            }
            if let Some(effort) = self.effort {
                cmd.arg("EF").arg(effort);
            }
            if let Some(attributes) = self.attributes {
                cmd.arg("SETATTR").arg(attributes?);
            }
            if let Some(m) = self.max_connections {
                cmd.arg("M").arg(m);
            }
            let added: i64 = self.set.write(cmd).await?;
            Ok(added == 1)
        })
    }
}

#[derive(Clone, Debug)]
enum Target<'a> {
    Element(String),
    Vector(Vector<'a>),
}

/// The query of [`VectorSet::similar`], Redisson's `VectorSimilarArgs`.
#[derive(Clone, Debug)]
pub struct Similar<'a> {
    target: Target<'a>,
    count: Option<u64>,
    epsilon: Option<f64>,
    effort: Option<u64>,
    filter: Option<String>,
    filter_effort: Option<u64>,
    linear_scan: bool,
    main_thread: bool,
}

impl<'a> Similar<'a> {
    fn of(target: Target<'a>) -> Self {
        Self {
            target,
            count: None,
            epsilon: None,
            effort: None,
            filter: None,
            filter_effort: None,
            linear_scan: false,
            main_thread: false,
        }
    }

    /// Similar to the vector of `element` (`ELE`).
    pub fn element(element: impl Into<String>) -> Self {
        Self::of(Target::Element(element.into()))
    }

    /// Similar to `vector` (`FP32` or `VALUES`).
    pub fn vector(vector: impl Into<Vector<'a>>) -> Self {
        Self::of(Target::Vector(vector.into()))
    }

    /// At most `count` results (`COUNT`, 10 by default).
    pub fn count(mut self, count: u64) -> Self {
        self.count = Some(count);
        self
    }

    /// Only results within this distance, 0 to 1 (`EPSILON`).
    pub fn epsilon(mut self, epsilon: f64) -> Self {
        self.epsilon = Some(epsilon);
        self
    }

    /// The search effort (`EF`).
    pub fn effort(mut self, effort: u64) -> Self {
        self.effort = Some(effort);
        self
    }

    /// Only elements whose attributes satisfy `expression`, such as `.year > 1950` (`FILTER`).
    pub fn filter(mut self, expression: impl Into<String>) -> Self {
        self.filter = Some(expression.into());
        self
    }

    /// How many candidates the filter may look at (`FILTER-EF`).
    pub fn filter_effort(mut self, effort: u64) -> Self {
        self.filter_effort = Some(effort);
        self
    }

    /// An exact linear scan instead of the graph (`TRUTH`).
    pub fn linear_scan(mut self) -> Self {
        self.linear_scan = true;
        self
    }

    /// Runs on the server's main thread (`NOTHREAD`).
    pub fn main_thread(mut self) -> Self {
        self.main_thread = true;
        self
    }
}
