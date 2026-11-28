//! [`Search`], Redisson's `RSearch`: the query engine of Redis 8 or the RediSearch module (`FT.*`).

pub(crate) mod aggregate;
pub(crate) mod hybrid;
pub(crate) mod index;
pub(crate) mod query;

use crate::client::core::Core;
use crate::client::request::Request;
use crate::error::{Error, Result};
use crate::lua::Lua;
use aggregate::{aggregation_result, AggregationOptions, AggregationResult};
use bytes::Bytes;
use futures::{stream, Stream, TryStreamExt};
use hybrid::{hybrid_result, HybridQuery, HybridResult};
use index::{Field, IndexOptions};
use query::{search_result, QueryOptions, SearchResult};
use redis::Value;
use std::fmt;
use std::sync::{Arc, LazyLock};

const OBJECT: &str = "Search";

/// Redisson's `hasIndex`: `FT.INFO` through `pcall`, an unknown index being `0`.
static HAS_INDEX: LazyLock<Lua> = LazyLock::new(|| {
    Lua::from_lua(
        "local result = redis.pcall('FT.INFO', KEYS[1]) \
         if result.err then \
             local err = string.lower(result.err) \
             if string.find(err, ARGV[1]) or string.find(err, ARGV[2]) or string.find(err, ARGV[3]) then \
                 return 0 \
             else \
                 return redis.error_reply(result.err) \
             end \
         end \
         return 1 ",
    )
});

fn unsupported(error: Error) -> Error {
    match &error {
        Error::Redis(message)
            if message.to_ascii_lowercase().contains("unknown command")
                || message
                    .to_ascii_lowercase()
                    .contains("unknown redis command") =>
        {
            Error::Unsupported(format!(
                "{OBJECT} needs Redis 8.0 or newer, or the RediSearch module"
            ))
        }
        _ => error,
    }
}

/// The options of [`Search::spellcheck`], Redisson's `SpellcheckOptions`.
#[derive(Clone, Debug, Default)]
pub struct SpellcheckOptions {
    distance: Option<u32>,
    include: Option<(String, Vec<String>)>,
    exclude: Option<(String, Vec<String>)>,
    dialect: Option<u32>,
}

impl SpellcheckOptions {
    /// The server's defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// The largest Levenshtein distance of a suggestion (`DISTANCE`, 1 to 4).
    pub fn distance(mut self, distance: u32) -> Self {
        self.distance = Some(distance);
        self
    }

    /// Suggests terms of this dictionary too (`TERMS INCLUDE`).
    pub fn include<S: Into<String>>(
        mut self,
        dictionary: impl Into<String>,
        terms: impl IntoIterator<Item = S>,
    ) -> Self {
        self.include = Some((
            dictionary.into(),
            terms.into_iter().map(Into::into).collect(),
        ));
        self
    }

    /// Never suggests terms of this dictionary (`TERMS EXCLUDE`).
    pub fn exclude<S: Into<String>>(
        mut self,
        dictionary: impl Into<String>,
        terms: impl IntoIterator<Item = S>,
    ) -> Self {
        self.exclude = Some((
            dictionary.into(),
            terms.into_iter().map(Into::into).collect(),
        ));
        self
    }

    /// The query dialect (`DIALECT`).
    pub fn dialect(mut self, dialect: u32) -> Self {
        self.dialect = Some(dialect);
        self
    }
}

/// What [`Search::info`] reports, Redisson's `IndexInfo`: the counts as numbers, every other field as reported.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct IndexInfo {
    /// `index_name`.
    pub name: String,
    /// `num_docs`.
    pub num_docs: u64,
    /// `max_doc_id`.
    pub max_doc_id: u64,
    /// `num_terms`.
    pub num_terms: u64,
    /// `num_records`.
    pub num_records: u64,
    /// `indexing`: whether the initial scan still runs.
    pub indexing: bool,
    /// `percent_indexed`.
    pub percent_indexed: f64,
    /// `hash_indexing_failures`.
    pub indexing_failures: u64,
    /// The attribute names of the schema.
    pub attributes: Vec<String>,
    /// Every field of the reply as JSON, nested replies included.
    pub raw: serde_json::Map<String, serde_json::Value>,
}

/// A reply as JSON: arrays stay arrays, bulk and simple strings become strings, numbers numbers.
pub(crate) fn to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Nil => serde_json::Value::Null,
        Value::Int(n) => serde_json::Value::from(*n),
        Value::Double(d) => serde_json::Value::from(*d),
        Value::Boolean(b) => serde_json::Value::from(*b),
        Value::Array(items) | Value::Set(items) => {
            serde_json::Value::Array(items.iter().map(to_json).collect())
        }
        Value::Map(entries) => serde_json::Value::Object(
            entries
                .iter()
                .filter_map(|(k, v)| Some((crate::reply::text(k)?, to_json(v))))
                .collect(),
        ),
        other => crate::reply::text(other)
            .map(serde_json::Value::String)
            .unwrap_or(serde_json::Value::Null),
    }
}

fn flat_map(value: &Value) -> serde_json::Map<String, serde_json::Value> {
    crate::reply::array(value)
        .chunks(2)
        .filter_map(|pair| match pair {
            [k, v] => Some((crate::reply::text(k)?, to_json(v))),
            _ => None,
        })
        .collect()
}

fn as_u64(map: &serde_json::Map<String, serde_json::Value>, name: &str) -> u64 {
    match map.get(name) {
        Some(serde_json::Value::Number(n)) => n.as_u64().unwrap_or(0),
        Some(serde_json::Value::String(s)) => s.parse::<f64>().map_or(0, |f| f as u64),
        _ => 0,
    }
}

fn as_f64(map: &serde_json::Map<String, serde_json::Value>, name: &str) -> f64 {
    match map.get(name) {
        Some(serde_json::Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(serde_json::Value::String(s)) => s.parse().unwrap_or(0.0),
        _ => 0.0,
    }
}

/// What [`Search::profile_search`] returns, Redisson's `SearchProfileResult`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct SearchProfile {
    /// The search result.
    pub result: SearchResult,
    /// The profile, as the server reports it.
    pub profile: serde_json::Value,
}

/// What [`Search::profile_aggregate`] returns, Redisson's `AggregateProfileResult`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct AggregateProfile {
    /// The aggregation result.
    pub result: AggregationResult,
    /// The profile, as the server reports it.
    pub profile: serde_json::Value,
}

/// **Experimental.** The query engine of Redis 8 or the RediSearch module (`FT.*`), Redisson's `RSearch`: indexes over
/// hashes or JSON documents, full-text, numeric, tag, geo and vector queries, aggregations, spellchecking, synonyms
/// and dictionaries.
///
/// An index is not a key: `Search` is a handle on the client, and every method names the index. On a server without
/// the commands every method returns [`Error::Unsupported`].
///
/// ```no_run
/// # async fn run(client: redissun::Client) -> redissun::Result<()> {
/// use redissun::search::{Field, IndexOptions, QueryOptions};
///
/// let search = client.search();
/// search
///     .create_index("idx:docs", &IndexOptions::new().prefix(["doc:"]), &[Field::text("title"), Field::numeric("year")])
///     .await?;
/// let found = search.search("idx:docs", "@title:redis", &QueryOptions::new().limit(0, 10)).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Search {
    core: Arc<Core>,
}

impl fmt::Debug for Search {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Search")
    }
}

impl Search {
    pub(crate) fn new(core: Arc<Core>) -> Self {
        Self { core }
    }

    async fn write<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T> {
        self.core
            .query(Request::new(cmd))
            .await
            .map_err(unsupported)
    }

    async fn write_routed<T: redis::FromRedisValue>(
        &self,
        routing: &str,
        cmd: redis::Cmd,
    ) -> Result<T> {
        self.core
            .query(Request::new(cmd).key(routing.as_bytes()))
            .await
            .map_err(unsupported)
    }

    async fn read<T: redis::FromRedisValue>(&self, cmd: redis::Cmd) -> Result<T> {
        self.core
            .query(Request::new(cmd).read())
            .await
            .map_err(unsupported)
    }

    /// Creates `index` over `fields` (`FT.CREATE`), Redisson's `createIndex`. No fields is an [`Error::Config`].
    #[doc(alias = "createIndex")]
    pub async fn create_index(
        &self,
        index: &str,
        options: &IndexOptions,
        fields: &[Field],
    ) -> Result<()> {
        if fields.is_empty() {
            return Err(Error::Config(
                "At least one field index should be defined".into(),
            ));
        }
        let mut cmd = redis::cmd("FT.CREATE");
        cmd.arg(index);
        options.args(&mut cmd);
        cmd.arg("SCHEMA");
        for field in fields {
            field.args(&mut cmd);
        }
        let _: Value = self.write_routed(index, cmd).await?;
        Ok(())
    }

    /// Adds `fields` to `index` (`FT.ALTER … SCHEMA ADD`), Redisson's `alter`.
    pub async fn alter(
        &self,
        index: &str,
        skip_initial_scan: bool,
        fields: &[Field],
    ) -> Result<()> {
        let mut cmd = redis::cmd("FT.ALTER");
        cmd.arg(index);
        if skip_initial_scan {
            cmd.arg("SKIPINITIALSCAN");
        }
        cmd.arg("SCHEMA");
        for field in fields {
            cmd.arg("ADD");
            field.args(&mut cmd);
        }
        let _: Value = self.write_routed(index, cmd).await?;
        Ok(())
    }

    /// Deletes `index`, keeping the documents (`FT.DROPINDEX`), Redisson's `dropIndex`.
    #[doc(alias = "dropIndex")]
    pub async fn drop_index(&self, index: &str) -> Result<()> {
        let mut cmd = redis::cmd("FT.DROPINDEX");
        cmd.arg(index);
        let _: Value = self.write(cmd).await?;
        Ok(())
    }

    /// Deletes `index` and its documents (`FT.DROPINDEX … DD`), Redisson's `dropIndexAndDocuments`.
    #[doc(alias = "dropIndexAndDocuments")]
    pub async fn drop_index_and_documents(&self, index: &str) -> Result<()> {
        let mut cmd = redis::cmd("FT.DROPINDEX");
        cmd.arg(index).arg("DD");
        let _: Value = self.write(cmd).await?;
        Ok(())
    }

    /// Whether `index` exists, Redisson's `hasIndex`.
    #[doc(alias = "hasIndex")]
    pub async fn has_index(&self, index: &str) -> Result<bool> {
        let found: i64 = self
            .core
            .eval(
                &HAS_INDEX,
                vec![index.to_string()],
                vec![
                    Bytes::from_static(b"not found"),
                    Bytes::from_static(b"no such index"),
                    Bytes::from_static(b"unknown index"),
                ],
            )
            .await
            .map_err(unsupported)?;
        Ok(found == 1)
    }

    /// The names of every index (`FT._LIST`), Redisson's `getIndexes`.
    #[doc(alias = "getIndexes")]
    pub async fn indexes(&self) -> Result<Vec<String>> {
        self.read(redis::cmd("FT._LIST")).await
    }

    /// The index's settings and counts (`FT.INFO`), Redisson's `info`.
    pub async fn info(&self, index: &str) -> Result<IndexInfo> {
        let mut cmd = redis::cmd("FT.INFO");
        cmd.arg(index);
        let reply: Value = self.read(cmd).await?;
        let raw = flat_map(&reply);
        let attributes = match raw.get("attributes") {
            Some(serde_json::Value::Array(attrs)) => attrs
                .iter()
                .filter_map(|a| {
                    let items = a.as_array()?;
                    let at = items.iter().position(|v| v.as_str() == Some("attribute"))?;
                    items.get(at + 1)?.as_str().map(str::to_string)
                })
                .collect(),
            _ => Vec::new(),
        };
        Ok(IndexInfo {
            name: raw
                .get("index_name")
                .and_then(|v| v.as_str())
                .unwrap_or(index)
                .to_string(),
            num_docs: as_u64(&raw, "num_docs"),
            max_doc_id: as_u64(&raw, "max_doc_id"),
            num_terms: as_u64(&raw, "num_terms"),
            num_records: as_u64(&raw, "num_records"),
            indexing: as_u64(&raw, "indexing") != 0,
            percent_indexed: as_f64(&raw, "percent_indexed"),
            indexing_failures: as_u64(&raw, "hash_indexing_failures"),
            attributes,
            raw,
        })
    }

    /// Searches `index` (`FT.SEARCH`), Redisson's `search`.
    pub async fn search(
        &self,
        index: &str,
        query: &str,
        options: &QueryOptions,
    ) -> Result<SearchResult> {
        let mut cmd = redis::cmd("FT.SEARCH");
        cmd.arg(index).arg(query);
        options.args(&mut cmd)?;
        let reply: Value = self.read(cmd).await?;
        search_result(&reply, options.shape())
    }

    /// Aggregates over `index` (`FT.AGGREGATE`), Redisson's `aggregate`. With
    /// [`AggregationOptions::with_cursor`], read the rest with [`read_cursor`](Search::read_cursor) or use
    /// [`aggregate_stream`](Search::aggregate_stream).
    pub async fn aggregate(
        &self,
        index: &str,
        query: &str,
        options: &AggregationOptions,
    ) -> Result<AggregationResult> {
        let mut cmd = redis::cmd("FT.AGGREGATE");
        cmd.arg(index).arg(query);
        options.args(&mut cmd);
        // A cursor lives on the node that made it, so the cursor reads go to the same one.
        let reply: Value = self.write_routed(index, cmd).await?;
        aggregation_result(&reply, options.with_cursor_set())
    }

    /// Every row of an aggregation, read through a cursor, Redisson's `aggregate(index, query,
    /// IterableAggregationOptions)`. A cursor is used whether `options` asks for one or not.
    pub fn aggregate_stream<'a>(
        &'a self,
        index: &'a str,
        query: &'a str,
        options: &AggregationOptions,
    ) -> impl Stream<Item = Result<Vec<(String, Bytes)>>> + 'a {
        let options = if options.with_cursor_set() {
            options.clone()
        } else {
            options.clone().with_cursor(None, None)
        };
        enum State {
            Start(Box<AggregationOptions>),
            Cursor(u64),
            Done,
        }
        stream::try_unfold(State::Start(Box::new(options)), move |state| async move {
            let page = match state {
                State::Done => return Ok::<_, Error>(None),
                State::Start(options) => self.aggregate(index, query, &options).await?,
                State::Cursor(cursor) => self.read_cursor(index, cursor, None).await?,
            };
            let next = match page.cursor {
                Some(cursor) => State::Cursor(cursor),
                None => State::Done,
            };
            Ok(Some((stream::iter(page.rows.into_iter().map(Ok)), next)))
        })
        .try_flatten()
    }

    /// The next rows of a cursor (`FT.CURSOR READ`), Redisson's `readCursor`.
    #[doc(alias = "readCursor")]
    pub async fn read_cursor(
        &self,
        index: &str,
        cursor: u64,
        count: Option<u64>,
    ) -> Result<AggregationResult> {
        let mut cmd = redis::cmd("FT.CURSOR");
        cmd.arg("READ").arg(index).arg(cursor);
        if let Some(count) = count {
            cmd.arg("COUNT").arg(count);
        }
        let reply: Value = self.write_routed(index, cmd).await?;
        aggregation_result(&reply, true)
    }

    /// Deletes a cursor (`FT.CURSOR DEL`), Redisson's `delCursor`.
    #[doc(alias = "delCursor")]
    pub async fn del_cursor(&self, index: &str, cursor: u64) -> Result<()> {
        let mut cmd = redis::cmd("FT.CURSOR");
        cmd.arg("DEL").arg(index).arg(cursor);
        let _: Value = self.write_routed(index, cmd).await?;
        Ok(())
    }

    /// Searches with a profile of where the time went (`FT.PROFILE … SEARCH`), Redisson's `profileSearch`.
    #[doc(alias = "profileSearch")]
    pub async fn profile_search(
        &self,
        index: &str,
        query: &str,
        options: &QueryOptions,
        limited: bool,
    ) -> Result<SearchProfile> {
        let mut cmd = redis::cmd("FT.PROFILE");
        cmd.arg(index).arg("SEARCH");
        if limited {
            cmd.arg("LIMITED");
        }
        cmd.arg("QUERY").arg(query);
        options.args(&mut cmd)?;
        let reply: Value = self.read(cmd).await?;
        let items = crate::reply::array(&reply);
        Ok(SearchProfile {
            result: search_result(
                items.first().ok_or_else(crate::reply::malformed)?,
                options.shape(),
            )?,
            profile: items.get(1).map(to_json).unwrap_or(serde_json::Value::Null),
        })
    }

    /// Aggregates with a profile (`FT.PROFILE … AGGREGATE`), Redisson's `profileAggregate`.
    #[doc(alias = "profileAggregate")]
    pub async fn profile_aggregate(
        &self,
        index: &str,
        query: &str,
        options: &AggregationOptions,
        limited: bool,
    ) -> Result<AggregateProfile> {
        let mut cmd = redis::cmd("FT.PROFILE");
        cmd.arg(index).arg("AGGREGATE");
        if limited {
            cmd.arg("LIMITED");
        }
        cmd.arg("QUERY").arg(query);
        options.args(&mut cmd);
        let reply: Value = self.read(cmd).await?;
        let items = crate::reply::array(&reply);
        Ok(AggregateProfile {
            result: aggregation_result(
                items.first().ok_or_else(crate::reply::malformed)?,
                options.with_cursor_set(),
            )?,
            profile: items.get(1).map(to_json).unwrap_or(serde_json::Value::Null),
        })
    }

    /// A text and a vector query fused into one ranking (`FT.HYBRID`, Redis 8.4+), Redisson's `hybridSearch`.
    #[doc(alias = "hybridSearch")]
    pub async fn hybrid_search(&self, index: &str, query: &HybridQuery) -> Result<HybridResult> {
        let mut cmd = redis::cmd("FT.HYBRID");
        cmd.arg(index);
        query.args(&mut cmd);
        let reply: Value = self.read(cmd).await?;
        hybrid_result(&reply)
    }

    /// Adds `alias` for `index` (`FT.ALIASADD`), Redisson's `addAlias`.
    #[doc(alias = "addAlias")]
    pub async fn add_alias(&self, alias: &str, index: &str) -> Result<()> {
        let mut cmd = redis::cmd("FT.ALIASADD");
        cmd.arg(alias).arg(index);
        let _: Value = self.write_routed(alias, cmd).await?;
        Ok(())
    }

    /// Removes `alias` (`FT.ALIASDEL`), Redisson's `delAlias`.
    #[doc(alias = "delAlias")]
    pub async fn del_alias(&self, alias: &str) -> Result<()> {
        let mut cmd = redis::cmd("FT.ALIASDEL");
        cmd.arg(alias);
        let _: Value = self.write_routed(alias, cmd).await?;
        Ok(())
    }

    /// Points `alias` at `index` (`FT.ALIASUPDATE`), Redisson's `updateAlias`.
    #[doc(alias = "updateAlias")]
    pub async fn update_alias(&self, alias: &str, index: &str) -> Result<()> {
        let mut cmd = redis::cmd("FT.ALIASUPDATE");
        cmd.arg(alias).arg(index);
        let _: Value = self.write_routed(alias, cmd).await?;
        Ok(())
    }

    /// The aliases of `index` (`FT.ALIASLIST`), Redisson's `getAliases`.
    #[doc(alias = "getAliases")]
    pub async fn aliases(&self, index: &str) -> Result<Vec<String>> {
        let mut cmd = redis::cmd("FT.ALIASLIST");
        cmd.arg(index);
        self.read(cmd).await
    }

    /// The engine's settings matching `parameter` (`FT.CONFIG GET`, `*` for all), Redisson's `getConfig`.
    #[doc(alias = "getConfig")]
    pub async fn config(&self, parameter: &str) -> Result<Vec<(String, String)>> {
        let mut cmd = redis::cmd("FT.CONFIG");
        cmd.arg("GET").arg(parameter);
        let reply: Value = self.read(cmd).await?;
        Ok(crate::reply::array(&reply)
            .iter()
            .filter_map(|pair| {
                let items = crate::reply::array(pair);
                let name = items.first().and_then(crate::reply::text)?;
                let value = items
                    .get(1)
                    .and_then(crate::reply::text)
                    .unwrap_or_default();
                Some((name, value))
            })
            .collect())
    }

    /// Changes a setting (`FT.CONFIG SET`), Redisson's `setConfig`.
    #[doc(alias = "setConfig")]
    pub async fn set_config(&self, parameter: &str, value: &str) -> Result<()> {
        let mut cmd = redis::cmd("FT.CONFIG");
        cmd.arg("SET").arg(parameter).arg(value);
        let _: Value = self.write(cmd).await?;
        Ok(())
    }

    /// Adds terms to a dictionary (`FT.DICTADD`); how many were new. Redisson's `addDict`.
    #[doc(alias = "addDict")]
    pub async fn dict_add(&self, dictionary: &str, terms: &[&str]) -> Result<u64> {
        let mut cmd = redis::cmd("FT.DICTADD");
        cmd.arg(dictionary).arg(terms);
        self.write_routed(dictionary, cmd).await
    }

    /// Removes terms from a dictionary (`FT.DICTDEL`); how many were there. Redisson's `delDict`.
    #[doc(alias = "delDict")]
    pub async fn dict_del(&self, dictionary: &str, terms: &[&str]) -> Result<u64> {
        let mut cmd = redis::cmd("FT.DICTDEL");
        cmd.arg(dictionary).arg(terms);
        self.write_routed(dictionary, cmd).await
    }

    /// Every term of a dictionary (`FT.DICTDUMP`), Redisson's `dumpDict`.
    #[doc(alias = "dumpDict")]
    pub async fn dict_dump(&self, dictionary: &str) -> Result<Vec<String>> {
        let mut cmd = redis::cmd("FT.DICTDUMP");
        cmd.arg(dictionary);
        self.write_routed(dictionary, cmd).await
    }

    /// Suggestions for the misspelled terms of `query` (`FT.SPELLCHECK`): each term with its suggestions and
    /// their scores, Redisson's `spellcheck`.
    pub async fn spellcheck(
        &self,
        index: &str,
        query: &str,
        options: &SpellcheckOptions,
    ) -> Result<Vec<(String, Vec<(String, f64)>)>> {
        let mut cmd = redis::cmd("FT.SPELLCHECK");
        cmd.arg(index).arg(query);
        if let Some(distance) = options.distance {
            cmd.arg("DISTANCE").arg(distance);
        }
        if let Some((dictionary, terms)) = &options.exclude {
            cmd.arg("TERMS").arg("EXCLUDE").arg(dictionary).arg(terms);
        }
        if let Some((dictionary, terms)) = &options.include {
            cmd.arg("TERMS").arg("INCLUDE").arg(dictionary).arg(terms);
        }
        if let Some(dialect) = options.dialect {
            cmd.arg("DIALECT").arg(dialect);
        }
        let reply: Value = self.read(cmd).await?;
        // [["TERM", term, [[score, suggestion], …]], …]
        Ok(crate::reply::array(&reply)
            .iter()
            .filter_map(|entry| {
                let items = crate::reply::array(entry);
                let term = items.get(1).and_then(crate::reply::text)?;
                let suggestions = items
                    .get(2)
                    .map(|s| {
                        crate::reply::array(s)
                            .iter()
                            .filter_map(|pair| {
                                let p = crate::reply::array(pair);
                                let score = p.first().and_then(crate::reply::text)?.parse().ok()?;
                                Some((p.get(1).and_then(crate::reply::text)?, score))
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                Some((term, suggestions))
            })
            .collect())
    }

    /// Every synonym of `index` with its group ids (`FT.SYNDUMP`), Redisson's `dumpSynonyms`.
    #[doc(alias = "dumpSynonyms")]
    pub async fn synonyms(&self, index: &str) -> Result<Vec<(String, Vec<String>)>> {
        let mut cmd = redis::cmd("FT.SYNDUMP");
        cmd.arg(index);
        let reply: Value = self.read(cmd).await?;
        Ok(crate::reply::array(&reply)
            .chunks(2)
            .filter_map(|pair| match pair {
                [term, groups] => Some((
                    crate::reply::text(term)?,
                    crate::reply::array(groups)
                        .iter()
                        .filter_map(crate::reply::text)
                        .collect(),
                )),
                _ => None,
            })
            .collect())
    }

    /// Puts `terms` in the synonym group `group` (`FT.SYNUPDATE`), Redisson's `updateSynonyms`.
    #[doc(alias = "updateSynonyms")]
    pub async fn update_synonyms(&self, index: &str, group: &str, terms: &[&str]) -> Result<()> {
        let mut cmd = redis::cmd("FT.SYNUPDATE");
        cmd.arg(index).arg(group).arg(terms);
        let _: Value = self.write_routed(index, cmd).await?;
        Ok(())
    }
}
