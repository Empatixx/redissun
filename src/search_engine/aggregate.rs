//! The options of `FT.AGGREGATE`, Redisson's `AggregationOptions`, and what it returns.

use super::query::{pairs, SortOrder};
use crate::error::Result;
use bytes::Bytes;
use redis::Value;
use std::time::Duration;

/// A reducer of a `GROUPBY`, Redisson's `Reducer`: a function such as `COUNT`, `SUM`, `AVG`, `TOLIST`, with its
/// arguments and an optional name for the result.
#[derive(Clone, Debug, PartialEq)]
pub struct Reducer {
    function: String,
    args: Vec<String>,
    alias: Option<String>,
}

impl Reducer {
    /// `REDUCE function nargs args…`.
    pub fn new<S: Into<String>>(
        function: impl Into<String>,
        args: impl IntoIterator<Item = S>,
    ) -> Self {
        Self {
            function: function.into(),
            args: args.into_iter().map(Into::into).collect(),
            alias: None,
        }
    }

    /// `COUNT`.
    pub fn count() -> Self {
        Self::new("COUNT", std::iter::empty::<String>())
    }

    /// `SUM @field`, and likewise for the other one-argument reducers.
    pub fn sum(field: impl Into<String>) -> Self {
        Self::new("SUM", [field])
    }

    /// `AVG @field`.
    pub fn avg(field: impl Into<String>) -> Self {
        Self::new("AVG", [field])
    }

    /// `MIN @field`.
    pub fn min(field: impl Into<String>) -> Self {
        Self::new("MIN", [field])
    }

    /// `MAX @field`.
    pub fn max(field: impl Into<String>) -> Self {
        Self::new("MAX", [field])
    }

    /// `COUNT_DISTINCT @field`.
    pub fn count_distinct(field: impl Into<String>) -> Self {
        Self::new("COUNT_DISTINCT", [field])
    }

    /// `TOLIST @field`.
    pub fn to_list(field: impl Into<String>) -> Self {
        Self::new("TOLIST", [field])
    }

    /// Names the result (`AS`).
    pub fn alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = Some(alias.into());
        self
    }

    pub(crate) fn args(&self, cmd: &mut redis::Cmd) {
        cmd.arg("REDUCE")
            .arg(&self.function)
            .arg(self.args.len())
            .arg(&self.args);
        if let Some(alias) = &self.alias {
            cmd.arg("AS").arg(alias);
        }
    }
}

/// A `GROUPBY` with its reducers, Redisson's `GroupBy`.
#[derive(Clone, Debug, PartialEq)]
pub struct GroupBy {
    fields: Vec<String>,
    reducers: Vec<Reducer>,
}

impl GroupBy {
    /// Groups by these fields (`@name`).
    pub fn new<S: Into<String>>(fields: impl IntoIterator<Item = S>) -> Self {
        Self {
            fields: fields.into_iter().map(Into::into).collect(),
            reducers: Vec::new(),
        }
    }

    /// Adds a reducer.
    pub fn reduce(mut self, reducer: Reducer) -> Self {
        self.reducers.push(reducer);
        self
    }

    pub(crate) fn args(&self, cmd: &mut redis::Cmd) {
        cmd.arg("GROUPBY").arg(self.fields.len()).arg(&self.fields);
        for reducer in &self.reducers {
            reducer.args(cmd);
        }
    }
}

/// The options of `FT.AGGREGATE`, Redisson's `AggregationOptions`.
#[derive(Clone, Debug, Default)]
pub struct AggregationOptions {
    verbatim: bool,
    load: Vec<String>,
    load_all: bool,
    timeout: Option<Duration>,
    group_by: Vec<GroupBy>,
    sort_by: Vec<(String, SortOrder)>,
    sort_max: Option<u64>,
    sort_with_count: bool,
    apply: Vec<(String, String)>,
    limit: Option<(u64, u64)>,
    filter: Option<String>,
    cursor: Option<(Option<u64>, Option<Duration>)>,
    params: Vec<(String, Bytes)>,
    dialect: Option<u32>,
}

impl AggregationOptions {
    /// No steps.
    pub fn new() -> Self {
        Self::default()
    }

    /// No stemming of the query terms (`VERBATIM`).
    pub fn verbatim(mut self) -> Self {
        self.verbatim = true;
        self
    }

    /// Loads these document attributes (`LOAD n …`).
    pub fn load<S: Into<String>>(mut self, fields: impl IntoIterator<Item = S>) -> Self {
        self.load = fields.into_iter().map(Into::into).collect();
        self
    }

    /// Loads every attribute (`LOAD *`).
    pub fn load_all(mut self) -> Self {
        self.load_all = true;
        self
    }

    /// The query's own time limit (`TIMEOUT`, in milliseconds).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Adds a `GROUPBY` step.
    pub fn group_by(mut self, group: GroupBy) -> Self {
        self.group_by.push(group);
        self
    }

    /// Sorts by `field` (`SORTBY`); call again for more fields.
    pub fn sort_by(mut self, field: impl Into<String>, order: SortOrder) -> Self {
        self.sort_by.push((field.into(), order));
        self
    }

    /// Keeps the first `max` rows of the sort (`MAX`).
    pub fn sort_max(mut self, max: u64) -> Self {
        self.sort_max = Some(max);
        self
    }

    /// `WITHCOUNT` after the sort.
    pub fn sort_with_count(mut self) -> Self {
        self.sort_with_count = true;
        self
    }

    /// Adds a computed attribute (`APPLY expression AS name`).
    pub fn apply(mut self, expression: impl Into<String>, alias: impl Into<String>) -> Self {
        self.apply.push((expression.into(), alias.into()));
        self
    }

    /// Skips `offset` rows and returns at most `count` (`LIMIT`).
    pub fn limit(mut self, offset: u64, count: u64) -> Self {
        self.limit = Some((offset, count));
        self
    }

    /// Keeps the rows for which `expression` holds (`FILTER`).
    pub fn filter(mut self, expression: impl Into<String>) -> Self {
        self.filter = Some(expression.into());
        self
    }

    /// Returns a cursor (`WITHCURSOR`) reading `count` rows at a time, kept for `max_idle` without use.
    pub fn with_cursor(mut self, count: Option<u64>, max_idle: Option<Duration>) -> Self {
        self.cursor = Some((count, max_idle));
        self
    }

    /// A query parameter `$name` (`PARAMS`).
    pub fn param(mut self, name: impl Into<String>, value: impl Into<Bytes>) -> Self {
        self.params.push((name.into(), value.into()));
        self
    }

    /// The query dialect (`DIALECT`).
    pub fn dialect(mut self, dialect: u32) -> Self {
        self.dialect = Some(dialect);
        self
    }

    pub(crate) fn with_cursor_set(&self) -> bool {
        self.cursor.is_some()
    }

    /// Redisson's `createAggregateArgs` after the index and the query.
    pub(crate) fn args(&self, cmd: &mut redis::Cmd) {
        if self.verbatim {
            cmd.arg("VERBATIM");
        }
        if !self.load.is_empty() {
            cmd.arg("LOAD").arg(self.load.len()).arg(&self.load);
        }
        if let Some(timeout) = self.timeout {
            cmd.arg("TIMEOUT").arg(timeout.as_millis() as u64);
        }
        if self.load_all {
            cmd.arg("LOAD").arg("*");
        }
        for group in &self.group_by {
            group.args(cmd);
        }
        if !self.sort_by.is_empty() {
            cmd.arg("SORTBY").arg(self.sort_by.len() * 2);
            for (field, order) in &self.sort_by {
                cmd.arg(field).arg(order.keyword());
            }
            if let Some(max) = self.sort_max {
                cmd.arg("MAX").arg(max);
            }
            if self.sort_with_count {
                cmd.arg("WITHCOUNT");
            }
        }
        for (expression, alias) in &self.apply {
            cmd.arg("APPLY").arg(expression).arg("AS").arg(alias);
        }
        if let Some((offset, count)) = self.limit {
            cmd.arg("LIMIT").arg(offset).arg(count);
        }
        if let Some(filter) = &self.filter {
            cmd.arg("FILTER").arg(filter);
        }
        if let Some((count, max_idle)) = self.cursor {
            cmd.arg("WITHCURSOR");
            if let Some(count) = count {
                cmd.arg("COUNT").arg(count);
            }
            if let Some(max_idle) = max_idle {
                cmd.arg("MAXIDLE").arg(max_idle.as_millis() as u64);
            }
        }
        if !self.params.is_empty() {
            cmd.arg("PARAMS").arg(self.params.len() * 2);
            for (name, value) in &self.params {
                cmd.arg(name).arg(value.as_ref());
            }
        }
        if let Some(dialect) = self.dialect {
            cmd.arg("DIALECT").arg(dialect);
        }
    }
}

/// What `FT.AGGREGATE` and `FT.CURSOR READ` return, Redisson's `AggregationResult`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct AggregationResult {
    /// The number of rows the server reports.
    pub total: u64,
    /// The rows, each its attributes in order.
    pub rows: Vec<Vec<(String, Bytes)>>,
    /// The cursor to read the next rows with, `None` when there are none or no cursor was asked for.
    pub cursor: Option<u64>,
}

fn rows(value: &Value) -> (u64, Vec<Vec<(String, Bytes)>>) {
    let items = crate::reply::array(value);
    let total = items
        .first()
        .and_then(crate::reply::number)
        .and_then(|n| u64::try_from(n).ok())
        .unwrap_or(0);
    (total, items.iter().skip(1).map(pairs).collect())
}

/// Parses `FT.AGGREGATE`: `[total, row…]`, or `[[total, row…], cursor]` with a cursor.
pub(crate) fn aggregation_result(reply: &Value, with_cursor: bool) -> Result<AggregationResult> {
    if !with_cursor {
        let (total, rows) = rows(reply);
        return Ok(AggregationResult {
            total,
            rows,
            cursor: None,
        });
    }
    let items = crate::reply::array(reply);
    let (total, rows) = items
        .first()
        .map(rows)
        .ok_or_else(crate::reply::malformed)?;
    let cursor = items
        .get(1)
        .and_then(crate::reply::number)
        .and_then(|n| u64::try_from(n).ok())
        .filter(|c| *c != 0);
    Ok(AggregationResult {
        total,
        rows,
        cursor,
    })
}
