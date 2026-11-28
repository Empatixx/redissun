//! `FT.HYBRID`, Redisson's `hybridSearch`: a text query and a vector similarity, fused into one ranking (Redis 8.4+).

use super::aggregate::GroupBy;
use super::query::{pairs, SortOrder};
use crate::error::Result;
use bytes::Bytes;
use redis::Value;

/// How the vector side finds its candidates, Redisson's `VectorSimilarityParams.VectorSearchMode`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum VectorSearch {
    /// The `k` nearest (`KNN`), with optional `EF_RUNTIME`, `YIELD_DISTANCE_AS` and `SHARD_K_RATIO`.
    Knn {
        /// `K`.
        k: u64,
        /// `EF_RUNTIME`.
        ef_runtime: Option<u64>,
        /// `YIELD_DISTANCE_AS`.
        distance_alias: Option<String>,
        /// `SHARD_K_RATIO`.
        shard_k_ratio: Option<f64>,
    },
    /// Everything within `radius` (`RANGE`), with an optional `EPSILON`.
    Range {
        /// `RADIUS`.
        radius: f64,
        /// `EPSILON`.
        epsilon: Option<f64>,
    },
}

/// How the two rankings are fused, Redisson's `Combine`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Combine {
    /// Reciprocal rank fusion (`RRF`): `CONSTANT`, `WINDOW`, and a name for the fused score.
    Rrf {
        /// `CONSTANT`.
        constant: Option<f64>,
        /// `WINDOW`.
        window: Option<u64>,
        /// `YIELD_SCORE_AS`.
        score_alias: Option<String>,
    },
    /// A weighted sum (`LINEAR`): `ALPHA` for the text score, `BETA` for the vector score.
    Linear {
        /// `ALPHA`.
        alpha: Option<f64>,
        /// `BETA`.
        beta: Option<f64>,
        /// `WINDOW`.
        window: Option<u64>,
        /// `YIELD_SCORE_AS`.
        score_alias: Option<String>,
    },
}

/// The arguments of [`Search::hybrid_search`](super::Search::hybrid_search), Redisson's `HybridQueryArgs`.
#[derive(Clone, Debug)]
pub struct HybridQuery {
    query: String,
    scorer: Option<String>,
    query_score_alias: Option<String>,
    field: String,
    vector_param: String,
    vector: Option<VectorSearch>,
    vector_score_alias: Option<String>,
    vector_filter: Option<String>,
    combine: Option<Combine>,
    limit: Option<(u64, u64)>,
    sort: Option<(String, Option<SortOrder>)>,
    no_sort: bool,
    load: Vec<String>,
    group_by: Vec<GroupBy>,
    apply: Vec<(String, String)>,
    post_filter: Option<String>,
    params: Vec<(String, Bytes)>,
    timeout: Option<std::time::Duration>,
}

impl HybridQuery {
    /// The text `query`, and a vector similarity on `field` against the parameter `vector_param` (such as `$vec`,
    /// set with [`param`](HybridQuery::param)).
    pub fn new(
        query: impl Into<String>,
        field: impl Into<String>,
        vector_param: impl Into<String>,
    ) -> Self {
        Self {
            query: query.into(),
            scorer: None,
            query_score_alias: None,
            field: field.into(),
            vector_param: vector_param.into(),
            vector: None,
            vector_score_alias: None,
            vector_filter: None,
            combine: None,
            limit: None,
            sort: None,
            no_sort: false,
            load: Vec::new(),
            group_by: Vec::new(),
            apply: Vec::new(),
            post_filter: None,
            params: Vec::new(),
            timeout: None,
        }
    }

    /// The text side's scorer (`SCORER`).
    pub fn scorer(mut self, scorer: impl Into<String>) -> Self {
        self.scorer = Some(scorer.into());
        self
    }

    /// A name for the text score (`YIELD_SCORE_AS`).
    pub fn query_score_alias(mut self, alias: impl Into<String>) -> Self {
        self.query_score_alias = Some(alias.into());
        self
    }

    /// How the vector side searches (`KNN` or `RANGE`).
    pub fn vector_search(mut self, mode: VectorSearch) -> Self {
        self.vector = Some(mode);
        self
    }

    /// A name for the vector score (`YIELD_SCORE_AS`).
    pub fn vector_score_alias(mut self, alias: impl Into<String>) -> Self {
        self.vector_score_alias = Some(alias.into());
        self
    }

    /// Filters the vector candidates (`FILTER`).
    pub fn vector_filter(mut self, filter: impl Into<String>) -> Self {
        self.vector_filter = Some(filter.into());
        self
    }

    /// How the rankings are fused (`COMBINE`).
    pub fn combine(mut self, combine: Combine) -> Self {
        self.combine = Some(combine);
        self
    }

    /// `LIMIT offset count`.
    pub fn limit(mut self, offset: u64, count: u64) -> Self {
        self.limit = Some((offset, count));
        self
    }

    /// `SORTBY field [order]`.
    pub fn sort_by(mut self, field: impl Into<String>, order: Option<SortOrder>) -> Self {
        self.sort = Some((field.into(), order));
        self
    }

    /// `NOSORT`.
    pub fn no_sort(mut self) -> Self {
        self.no_sort = true;
        self
    }

    /// `LOAD n field…`.
    pub fn load<S: Into<String>>(mut self, fields: impl IntoIterator<Item = S>) -> Self {
        self.load = fields.into_iter().map(Into::into).collect();
        self
    }

    /// Adds a `GROUPBY`.
    pub fn group_by(mut self, group: GroupBy) -> Self {
        self.group_by.push(group);
        self
    }

    /// `APPLY expression AS name`.
    pub fn apply(mut self, expression: impl Into<String>, alias: impl Into<String>) -> Self {
        self.apply.push((expression.into(), alias.into()));
        self
    }

    /// Filters the fused results (`FILTER`).
    pub fn post_filter(mut self, filter: impl Into<String>) -> Self {
        self.post_filter = Some(filter.into());
        self
    }

    /// A parameter, such as the query vector's bytes (`PARAMS`).
    pub fn param(mut self, name: impl Into<String>, value: impl Into<Bytes>) -> Self {
        self.params.push((name.into(), value.into()));
        self
    }

    /// The query's own time limit (`TIMEOUT`, in milliseconds).
    pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Redisson's `hybridSearchAsync` arguments after the index.
    pub(crate) fn args(&self, cmd: &mut redis::Cmd) {
        cmd.arg("SEARCH").arg(&self.query);
        if let Some(scorer) = &self.scorer {
            cmd.arg("SCORER").arg(scorer);
        }
        if let Some(alias) = &self.query_score_alias {
            cmd.arg("YIELD_SCORE_AS").arg(alias);
        }
        cmd.arg("VSIM").arg(&self.field).arg(&self.vector_param);
        match &self.vector {
            Some(VectorSearch::Knn {
                k,
                ef_runtime,
                distance_alias,
                shard_k_ratio,
            }) => {
                let mut knn: Vec<String> = vec!["K".into(), k.to_string()];
                if let Some(ef) = ef_runtime {
                    knn.extend(["EF_RUNTIME".into(), ef.to_string()]);
                }
                if let Some(alias) = distance_alias {
                    knn.extend(["YIELD_DISTANCE_AS".into(), alias.clone()]);
                }
                if let Some(ratio) = shard_k_ratio {
                    knn.extend(["SHARD_K_RATIO".into(), ratio.to_string()]);
                }
                cmd.arg("KNN").arg(knn.len()).arg(knn);
            }
            Some(VectorSearch::Range { radius, epsilon }) => {
                let mut range: Vec<String> = vec!["RADIUS".into(), radius.to_string()];
                if let Some(epsilon) = epsilon {
                    range.extend(["EPSILON".into(), epsilon.to_string()]);
                }
                cmd.arg("RANGE").arg(range.len()).arg(range);
            }
            None => {}
        }
        if let Some(alias) = &self.vector_score_alias {
            cmd.arg("YIELD_SCORE_AS").arg(alias);
        }
        if let Some(filter) = &self.vector_filter {
            cmd.arg("FILTER").arg(filter);
        }
        if let Some(combine) = &self.combine {
            cmd.arg("COMBINE");
            let (name, args, alias): (&str, Vec<String>, &Option<String>) = match combine {
                Combine::Rrf {
                    constant,
                    window,
                    score_alias,
                } => {
                    let mut a = Vec::new();
                    if let Some(c) = constant {
                        a.extend(["CONSTANT".into(), c.to_string()]);
                    }
                    if let Some(w) = window {
                        a.extend(["WINDOW".into(), w.to_string()]);
                    }
                    ("RRF", a, score_alias)
                }
                Combine::Linear {
                    alpha,
                    beta,
                    window,
                    score_alias,
                } => {
                    let mut a = Vec::new();
                    if let Some(x) = alpha {
                        a.extend(["ALPHA".into(), x.to_string()]);
                    }
                    if let Some(x) = beta {
                        a.extend(["BETA".into(), x.to_string()]);
                    }
                    if let Some(w) = window {
                        a.extend(["WINDOW".into(), w.to_string()]);
                    }
                    ("LINEAR", a, score_alias)
                }
            };
            cmd.arg(name).arg(args.len()).arg(args);
            if let Some(alias) = alias {
                cmd.arg("YIELD_SCORE_AS").arg(alias);
            }
        }
        if let Some((offset, count)) = self.limit {
            cmd.arg("LIMIT").arg(offset).arg(count);
        }
        if let Some((field, order)) = &self.sort {
            cmd.arg("SORTBY")
                .arg(if order.is_some() { 2 } else { 1 })
                .arg(field);
            if let Some(order) = order {
                cmd.arg(order.keyword());
            }
        }
        if self.no_sort {
            cmd.arg("NOSORT");
        }
        if !self.load.is_empty() {
            cmd.arg("LOAD").arg(self.load.len()).arg(&self.load);
        }
        for group in &self.group_by {
            group.args(cmd);
        }
        for (expression, alias) in &self.apply {
            cmd.arg("APPLY").arg(expression).arg("AS").arg(alias);
        }
        if let Some(filter) = &self.post_filter {
            cmd.arg("FILTER").arg(filter);
        }
        if !self.params.is_empty() {
            cmd.arg("PARAMS").arg(self.params.len() * 2);
            for (name, value) in &self.params {
                cmd.arg(name).arg(value.as_ref());
            }
        }
        if let Some(timeout) = self.timeout {
            cmd.arg("TIMEOUT").arg(timeout.as_millis() as u64);
        }
    }
}

/// What `FT.HYBRID` returns, Redisson's `HybridSearchResult`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct HybridResult {
    /// The number of results the server reports.
    pub total: u64,
    /// The rows, each its attributes in order.
    pub rows: Vec<Vec<(String, Bytes)>>,
    /// The server's warnings.
    pub warnings: Vec<String>,
    /// The execution time the server reports, in milliseconds.
    pub execution_time: Option<f64>,
}

pub(crate) fn hybrid_result(reply: &Value) -> Result<HybridResult> {
    let fields = crate::reply::array(reply);
    let mut result = HybridResult {
        total: 0,
        rows: Vec::new(),
        warnings: Vec::new(),
        execution_time: None,
    };
    for pair in fields.chunks(2) {
        let [name, value] = pair else { continue };
        match crate::reply::text(name).as_deref() {
            Some("total_results") => {
                result.total = crate::reply::number(value)
                    .and_then(|n| u64::try_from(n).ok())
                    .unwrap_or(0);
            }
            Some("results") => {
                result.rows = crate::reply::array(value).iter().map(pairs).collect();
            }
            Some("warnings") => {
                result.warnings = crate::reply::array(value)
                    .iter()
                    .filter_map(crate::reply::text)
                    .collect();
            }
            Some("execution_time") => {
                result.execution_time = crate::reply::text(value).and_then(|t| t.parse().ok());
            }
            _ => {}
        }
    }
    Ok(result)
}
