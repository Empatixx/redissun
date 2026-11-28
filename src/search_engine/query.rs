//! The options of `FT.SEARCH`, Redisson's `QueryOptions`, and what it returns.

use crate::error::{Error, Result};
use bytes::Bytes;
use redis::Value;
use serde::de::DeserializeOwned;
use std::time::Duration;

/// A geographic unit, Redisson's `GeoUnit`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum GeoUnit {
    /// `m`.
    Meters,
    /// `km`.
    Kilometers,
    /// `mi`.
    Miles,
    /// `ft`.
    Feet,
}

impl GeoUnit {
    fn keyword(self) -> &'static str {
        match self {
            GeoUnit::Meters => "m",
            GeoUnit::Kilometers => "km",
            GeoUnit::Miles => "mi",
            GeoUnit::Feet => "ft",
        }
    }
}

/// A sort direction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SortOrder {
    /// `ASC`.
    Asc,
    /// `DESC`.
    Desc,
}

impl SortOrder {
    pub(crate) fn keyword(self) -> &'static str {
        match self {
            SortOrder::Asc => "ASC",
            SortOrder::Desc => "DESC",
        }
    }
}

/// A numeric bound of [`QueryOptions::numeric_filter`], Redisson's `NumericFilter`.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub enum Bound {
    /// The value itself is included.
    Inclusive(f64),
    /// The value itself is excluded (`(value`).
    Exclusive(f64),
    /// No bound (`-inf` or `+inf`).
    Unbounded,
}

/// Redisson's `value(score, exclusive)`.
fn bound(b: Bound, low: bool) -> String {
    let (value, exclusive) = match b {
        Bound::Inclusive(v) => (v, false),
        Bound::Exclusive(v) => (v, true),
        Bound::Unbounded => (
            if low {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            },
            false,
        ),
    };
    if value.is_infinite() {
        return if value > 0.0 { "+inf" } else { "-inf" }.into();
    }
    format!("{}{value}", if exclusive { "(" } else { "" })
}

/// `SUMMARIZE`: fields, fragments, fragment length and separator.
type Summarize = (Vec<String>, Option<u64>, Option<u64>, Option<String>);
/// `HIGHLIGHT`: fields and the open and close tags.
type Highlight = (Vec<String>, Option<(String, String)>);

/// The options of `FT.SEARCH`, Redisson's `QueryOptions`.
#[derive(Clone, Debug, Default)]
pub struct QueryOptions {
    no_content: bool,
    verbatim: bool,
    no_stopwords: bool,
    with_scores: bool,
    with_sort_keys: bool,
    numeric: Vec<(String, String, String)>,
    geo: Vec<(String, f64, f64, f64, GeoUnit)>,
    in_keys: Vec<String>,
    in_fields: Vec<String>,
    returns: Vec<(String, Option<String>)>,
    summarize: Option<Summarize>,
    highlight: Option<Highlight>,
    slop: Option<u64>,
    timeout: Option<Duration>,
    in_order: bool,
    language: Option<String>,
    expander: Option<String>,
    scorer: Option<String>,
    explain_score: bool,
    sort_by: Option<(String, Option<SortOrder>, bool)>,
    limit: Option<(u64, u64)>,
    params: Vec<(String, Bytes)>,
    dialect: Option<u32>,
}

impl QueryOptions {
    /// The defaults: up to 10 documents with their attributes.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only the ids (`NOCONTENT`).
    pub fn no_content(mut self) -> Self {
        self.no_content = true;
        self
    }

    /// No stemming of the query terms (`VERBATIM`).
    pub fn verbatim(mut self) -> Self {
        self.verbatim = true;
        self
    }

    /// Keeps stopwords in the query (`NOSTOPWORDS`).
    pub fn no_stopwords(mut self) -> Self {
        self.no_stopwords = true;
        self
    }

    /// Each document's score (`WITHSCORES`).
    pub fn with_scores(mut self) -> Self {
        self.with_scores = true;
        self
    }

    /// Each document's sort key (`WITHSORTKEYS`).
    pub fn with_sort_keys(mut self) -> Self {
        self.with_sort_keys = true;
        self
    }

    /// Only documents whose numeric `field` is within `min`..`max` (`FILTER`).
    pub fn numeric_filter(mut self, field: impl Into<String>, min: Bound, max: Bound) -> Self {
        self.numeric
            .push((field.into(), bound(min, true), bound(max, false)));
        self
    }

    /// Only documents whose geo `field` is within `radius` of a point (`GEOFILTER`).
    pub fn geo_filter(
        mut self,
        field: impl Into<String>,
        longitude: f64,
        latitude: f64,
        radius: f64,
        unit: GeoUnit,
    ) -> Self {
        self.geo
            .push((field.into(), longitude, latitude, radius, unit));
        self
    }

    /// Only these keys (`INKEYS`).
    pub fn in_keys<S: Into<String>>(mut self, keys: impl IntoIterator<Item = S>) -> Self {
        self.in_keys = keys.into_iter().map(Into::into).collect();
        self
    }

    /// Only these fields are searched (`INFIELDS`).
    pub fn in_fields<S: Into<String>>(mut self, fields: impl IntoIterator<Item = S>) -> Self {
        self.in_fields = fields.into_iter().map(Into::into).collect();
        self
    }

    /// Returns this attribute (`RETURN`), under `alias` when given.
    pub fn returns(mut self, attribute: impl Into<String>, alias: Option<&str>) -> Self {
        self.returns
            .push((attribute.into(), alias.map(str::to_string)));
        self
    }

    /// Returns fragments around the matches (`SUMMARIZE`): of `fields` (all when empty), `frags` fragments of `len`
    /// words joined by `separator`.
    pub fn summarize<S: Into<String>>(
        mut self,
        fields: impl IntoIterator<Item = S>,
        frags: Option<u64>,
        len: Option<u64>,
        separator: Option<&str>,
    ) -> Self {
        self.summarize = Some((
            fields.into_iter().map(Into::into).collect(),
            frags,
            len,
            separator.map(str::to_string),
        ));
        self
    }

    /// Wraps matches in `tags` (`HIGHLIGHT`), in `fields` (all when empty).
    pub fn highlight<S: Into<String>>(
        mut self,
        fields: impl IntoIterator<Item = S>,
        tags: Option<(&str, &str)>,
    ) -> Self {
        self.highlight = Some((
            fields.into_iter().map(Into::into).collect(),
            tags.map(|(o, c)| (o.to_string(), c.to_string())),
        ));
        self
    }

    /// How many words may stand between the query terms (`SLOP`).
    pub fn slop(mut self, slop: u64) -> Self {
        self.slop = Some(slop);
        self
    }

    /// The query's own time limit (`TIMEOUT`, in milliseconds).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// The terms must appear in the query's order (`INORDER`).
    pub fn in_order(mut self) -> Self {
        self.in_order = true;
        self
    }

    /// The query's language (`LANGUAGE`).
    pub fn language(mut self, language: impl Into<String>) -> Self {
        self.language = Some(language.into());
        self
    }

    /// A query expander (`EXPANDER`).
    pub fn expander(mut self, expander: impl Into<String>) -> Self {
        self.expander = Some(expander.into());
        self
    }

    /// A scoring function, such as `BM25` (`SCORER`).
    pub fn scorer(mut self, scorer: impl Into<String>) -> Self {
        self.scorer = Some(scorer.into());
        self
    }

    /// Explains each score (`EXPLAINSCORE`, with [`with_scores`](QueryOptions::with_scores)).
    pub fn explain_score(mut self) -> Self {
        self.explain_score = true;
        self
    }

    /// Sorts by a sortable `field` (`SORTBY`), optionally with `WITHCOUNT`.
    pub fn sort_by(
        mut self,
        field: impl Into<String>,
        order: Option<SortOrder>,
        with_count: bool,
    ) -> Self {
        self.sort_by = Some((field.into(), order, with_count));
        self
    }

    /// Skips `offset` documents and returns at most `count` (`LIMIT`).
    pub fn limit(mut self, offset: u64, count: u64) -> Self {
        self.limit = Some((offset, count));
        self
    }

    /// A query parameter `$name` (`PARAMS`); needs [`dialect`](QueryOptions::dialect) 2 or more.
    pub fn param(mut self, name: impl Into<String>, value: impl Into<Bytes>) -> Self {
        self.params.push((name.into(), value.into()));
        self
    }

    /// The query dialect (`DIALECT`).
    pub fn dialect(mut self, dialect: u32) -> Self {
        self.dialect = Some(dialect);
        self
    }

    /// Redisson's `createSearchArgs` after the index and the query.
    pub(crate) fn args(&self, cmd: &mut redis::Cmd) -> Result<()> {
        if self.no_content {
            cmd.arg("NOCONTENT");
        }
        if self.verbatim {
            cmd.arg("VERBATIM");
        }
        if self.no_stopwords {
            cmd.arg("NOSTOPWORDS");
        }
        if self.with_scores {
            cmd.arg("WITHSCORES");
        }
        if self.with_sort_keys {
            cmd.arg("WITHSORTKEYS");
        }
        for (field, min, max) in &self.numeric {
            cmd.arg("FILTER").arg(field).arg(min).arg(max);
        }
        for (field, lon, lat, radius, unit) in &self.geo {
            cmd.arg("GEOFILTER")
                .arg(field)
                .arg(*lon)
                .arg(*lat)
                .arg(*radius)
                .arg(unit.keyword());
        }
        if !self.in_keys.is_empty() {
            cmd.arg("INKEYS").arg(self.in_keys.len()).arg(&self.in_keys);
        }
        if !self.in_fields.is_empty() {
            cmd.arg("INFIELDS")
                .arg(self.in_fields.len())
                .arg(&self.in_fields);
        }
        if !self.returns.is_empty() {
            let amount: usize = self
                .returns
                .iter()
                .map(|(_, alias)| if alias.is_some() { 3 } else { 1 })
                .sum();
            cmd.arg("RETURN").arg(amount);
            for (attribute, alias) in &self.returns {
                cmd.arg(attribute);
                if let Some(alias) = alias {
                    cmd.arg("AS").arg(alias);
                }
            }
        }
        if let Some((fields, frags, len, separator)) = &self.summarize {
            cmd.arg("SUMMARIZE");
            if !fields.is_empty() {
                cmd.arg("FIELDS").arg(fields.len()).arg(fields);
            }
            if let Some(frags) = frags {
                cmd.arg("FRAGS").arg(*frags);
            }
            if let Some(len) = len {
                cmd.arg("LEN").arg(*len);
            }
            if let Some(separator) = separator {
                cmd.arg("SEPARATOR").arg(separator);
            }
        }
        if let Some((fields, tags)) = &self.highlight {
            cmd.arg("HIGHLIGHT");
            if !fields.is_empty() {
                cmd.arg("FIELDS").arg(fields.len()).arg(fields);
            }
            if let Some((open, close)) = tags {
                cmd.arg("TAGS").arg(open).arg(close);
            }
        }
        if let Some(slop) = self.slop {
            cmd.arg("SLOP").arg(slop);
        }
        if let Some(timeout) = self.timeout {
            cmd.arg("TIMEOUT").arg(timeout.as_millis() as u64);
        }
        if self.in_order {
            cmd.arg("INORDER");
        }
        if let Some(language) = &self.language {
            cmd.arg("LANGUAGE").arg(language);
        }
        if let Some(expander) = &self.expander {
            cmd.arg("EXPANDER").arg(expander);
        }
        if let Some(scorer) = &self.scorer {
            cmd.arg("SCORER").arg(scorer);
        }
        if self.explain_score {
            cmd.arg("EXPLAINSCORE");
        }
        if let Some((field, order, with_count)) = &self.sort_by {
            cmd.arg("SORTBY").arg(field);
            if let Some(order) = order {
                cmd.arg(order.keyword());
            }
            if *with_count {
                cmd.arg("WITHCOUNT");
            }
        }
        if let Some((offset, count)) = self.limit {
            cmd.arg("LIMIT").arg(offset).arg(count);
        }
        if !self.params.is_empty() {
            if self.dialect.is_none_or(|d| d < 2) {
                return Err(Error::Config(
                    "When use 'PARAMS', you should set DIALECT to 2 or greater than 2.".into(),
                ));
            }
            cmd.arg("PARAMS").arg(self.params.len() * 2);
            for (name, value) in &self.params {
                cmd.arg(name).arg(value.as_ref());
            }
        }
        if let Some(dialect) = self.dialect {
            cmd.arg("DIALECT").arg(dialect);
        }
        Ok(())
    }

    pub(crate) fn shape(&self) -> Shape {
        Shape {
            content: !self.no_content,
            scores: self.with_scores,
            sort_keys: self.with_sort_keys,
            explain: self.explain_score,
        }
    }
}

/// Which parts each document of an `FT.SEARCH` reply has, in RESP2.
#[derive(Clone, Copy)]
pub(crate) struct Shape {
    pub(crate) content: bool,
    pub(crate) scores: bool,
    pub(crate) sort_keys: bool,
    pub(crate) explain: bool,
}

/// One document of a [`SearchResult`], Redisson's `Document`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Document {
    /// The key.
    pub id: String,
    /// The score, with [`QueryOptions::with_scores`].
    pub score: Option<f64>,
    /// The sort key, with [`QueryOptions::with_sort_keys`].
    pub sort_key: Option<String>,
    /// The attributes, in the server's order; `$` holds a JSON document's text.
    pub attributes: Vec<(String, Bytes)>,
}

impl Document {
    /// The attribute `name` as text.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.attributes
            .iter()
            .find(|(n, _)| n == name)
            .and_then(|(_, v)| std::str::from_utf8(v).ok())
    }

    /// The attribute `name` parsed as JSON, such as the `$` of a JSON document.
    pub fn json<T: DeserializeOwned>(&self, name: &str) -> Result<Option<T>> {
        self.attributes
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| serde_json::from_slice(v).map_err(|e| Error::Codec(e.to_string())))
            .transpose()
    }
}

/// What `FT.SEARCH` returns, Redisson's `SearchResult`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct SearchResult {
    /// The number of matching documents, of which `documents` holds one page.
    pub total: u64,
    /// The documents.
    pub documents: Vec<Document>,
}

pub(crate) fn pairs(value: &Value) -> Vec<(String, Bytes)> {
    crate::reply::array(value)
        .chunks(2)
        .filter_map(|pair| match pair {
            [name, value] => Some((crate::reply::text(name)?, crate::reply::bytes(value)?)),
            _ => None,
        })
        .collect()
}

/// Parses the RESP2 reply of `FT.SEARCH`: the total, then per document its id, score, sort key and attributes.
pub(crate) fn search_result(reply: &Value, shape: Shape) -> Result<SearchResult> {
    let items = crate::reply::array(reply);
    let total = items
        .first()
        .and_then(crate::reply::number)
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(crate::reply::malformed)?;
    let mut documents = Vec::new();
    let mut rest = items.iter().skip(1);
    while let Some(id) = rest.next() {
        let id = crate::reply::text(id).ok_or_else(crate::reply::malformed)?;
        let mut score = None;
        if shape.scores {
            let raw = rest.next().ok_or_else(crate::reply::malformed)?;
            score = if shape.explain {
                crate::reply::array(raw)
                    .first()
                    .and_then(crate::reply::text)
                    .and_then(|t| t.parse().ok())
            } else {
                crate::reply::text(raw).and_then(|t| t.parse().ok())
            };
        }
        let sort_key = if shape.sort_keys {
            rest.next().and_then(crate::reply::text)
        } else {
            None
        };
        let attributes = if shape.content {
            rest.next().map(pairs).unwrap_or_default()
        } else {
            Vec::new()
        };
        documents.push(Document {
            id,
            score,
            sort_key,
            attributes,
        });
    }
    Ok(SearchResult { total, documents })
}
