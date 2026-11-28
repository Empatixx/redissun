//! Index definitions of [`Search::create_index`](super::Search::create_index) and [`Search::alter`](super::Search::alter),
//! written as Redisson's `createIndexAsync` writes them.

use std::time::Duration;

/// What the index covers, Redisson's `IndexType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum IndexType {
    /// Hashes (the default).
    Hash,
    /// RedisJSON documents.
    Json,
}

/// The options of `FT.CREATE`, Redisson's `IndexOptions`.
#[derive(Clone, Debug, Default)]
pub struct IndexOptions {
    pub(crate) on: Option<IndexType>,
    pub(crate) prefix: Vec<String>,
    pub(crate) filter: Option<String>,
    pub(crate) language: Option<String>,
    pub(crate) language_field: Option<String>,
    pub(crate) score: Option<f64>,
    pub(crate) score_field: Option<String>,
    pub(crate) payload_field: Option<String>,
    pub(crate) max_text_fields: bool,
    pub(crate) temporary: Option<Duration>,
    pub(crate) no_offsets: bool,
    pub(crate) no_hl: bool,
    pub(crate) no_fields: bool,
    pub(crate) no_freqs: bool,
    pub(crate) stopwords: Option<Vec<String>>,
    pub(crate) skip_initial_scan: bool,
}

impl IndexOptions {
    /// The defaults: hashes, every key, the server's settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Hashes or JSON documents (`ON`).
    pub fn on(mut self, on: IndexType) -> Self {
        self.on = Some(on);
        self
    }

    /// Only keys with one of these prefixes (`PREFIX`).
    pub fn prefix<S: Into<String>>(mut self, prefixes: impl IntoIterator<Item = S>) -> Self {
        self.prefix = prefixes.into_iter().map(Into::into).collect();
        self
    }

    /// Only documents for which this expression holds (`FILTER`).
    pub fn filter(mut self, expression: impl Into<String>) -> Self {
        self.filter = Some(expression.into());
        self
    }

    /// The default language for stemming (`LANGUAGE`).
    pub fn language(mut self, language: impl Into<String>) -> Self {
        self.language = Some(language.into());
        self
    }

    /// The field holding each document's language (`LANGUAGE_FIELD`).
    pub fn language_field(mut self, field: impl Into<String>) -> Self {
        self.language_field = Some(field.into());
        self
    }

    /// The default document score (`SCORE`).
    pub fn score(mut self, score: f64) -> Self {
        self.score = Some(score);
        self
    }

    /// The field holding each document's score (`SCORE_FIELD`).
    pub fn score_field(mut self, field: impl Into<String>) -> Self {
        self.score_field = Some(field.into());
        self
    }

    /// The field holding each document's payload (`PAYLOAD_FIELD`).
    pub fn payload_field(mut self, field: impl Into<String>) -> Self {
        self.payload_field = Some(field.into());
        self
    }

    /// Allows more than 32 text fields (`MAXTEXTFIELDS`).
    pub fn max_text_fields(mut self) -> Self {
        self.max_text_fields = true;
        self
    }

    /// A temporary index that expires after `ttl` without use (`TEMPORARY`, in seconds).
    pub fn temporary(mut self, ttl: Duration) -> Self {
        self.temporary = Some(ttl);
        self
    }

    /// No term offsets (`NOOFFSETS`).
    pub fn no_offsets(mut self) -> Self {
        self.no_offsets = true;
        self
    }

    /// No highlighting support (`NOHL`).
    pub fn no_hl(mut self) -> Self {
        self.no_hl = true;
        self
    }

    /// No per-field term bits (`NOFIELDS`).
    pub fn no_fields(mut self) -> Self {
        self.no_fields = true;
        self
    }

    /// No term frequencies (`NOFREQS`).
    pub fn no_freqs(mut self) -> Self {
        self.no_freqs = true;
        self
    }

    /// The stopwords; an empty list means none (`STOPWORDS`).
    pub fn stopwords<S: Into<String>>(mut self, words: impl IntoIterator<Item = S>) -> Self {
        self.stopwords = Some(words.into_iter().map(Into::into).collect());
        self
    }

    /// Does not index the keys that exist already (`SKIPINITIALSCAN`).
    pub fn skip_initial_scan(mut self) -> Self {
        self.skip_initial_scan = true;
        self
    }

    pub(crate) fn args(&self, cmd: &mut redis::Cmd) {
        if let Some(on) = self.on {
            cmd.arg("ON").arg(match on {
                IndexType::Hash => "HASH",
                IndexType::Json => "JSON",
            });
        }
        if !self.prefix.is_empty() {
            cmd.arg("PREFIX").arg(self.prefix.len()).arg(&self.prefix);
        }
        if let Some(filter) = &self.filter {
            cmd.arg("FILTER").arg(filter);
        }
        if let Some(language) = &self.language {
            cmd.arg("LANGUAGE").arg(language);
        }
        if let Some(field) = &self.language_field {
            cmd.arg("LANGUAGE_FIELD").arg(field);
        }
        if let Some(score) = self.score {
            cmd.arg("SCORE").arg(score);
        }
        if let Some(field) = &self.score_field {
            cmd.arg("SCORE_FIELD").arg(field);
        }
        if let Some(field) = &self.payload_field {
            cmd.arg("PAYLOAD_FIELD").arg(field);
        }
        if self.max_text_fields {
            cmd.arg("MAXTEXTFIELDS");
        }
        if let Some(ttl) = self.temporary {
            cmd.arg("TEMPORARY").arg(ttl.as_secs());
        }
        if self.no_offsets {
            cmd.arg("NOOFFSETS");
        }
        if self.no_hl {
            cmd.arg("NOHL");
        }
        if self.no_fields {
            cmd.arg("NOFIELDS");
        }
        if self.no_freqs {
            cmd.arg("NOFREQS");
        }
        if let Some(words) = &self.stopwords {
            cmd.arg("STOPWORDS").arg(words.len()).arg(words);
        }
        if self.skip_initial_scan {
            cmd.arg("SKIPINITIALSCAN");
        }
    }
}

/// How a field is sortable, Redisson's `SortMode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SortMode {
    /// `SORTABLE`.
    Normalized,
    /// `SORTABLE UNF`.
    Unnormalized,
}

/// A phonetic matcher of a text field, Redisson's `PhoneticMatcher`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PhoneticMatcher {
    /// `dm:en`.
    DmEn,
    /// `dm:fr`.
    DmFr,
    /// `dm:pt`.
    DmPt,
    /// `dm:es`.
    DmEs,
}

impl PhoneticMatcher {
    fn keyword(self) -> &'static str {
        match self {
            PhoneticMatcher::DmEn => "dm:en",
            PhoneticMatcher::DmFr => "dm:fr",
            PhoneticMatcher::DmPt => "dm:pt",
            PhoneticMatcher::DmEs => "dm:es",
        }
    }
}

/// The element type of a vector field, Redisson's `VectorTypeParam.Type`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum VectorType {
    /// `FLOAT32`.
    Float32,
    /// `FLOAT64`.
    Float64,
    /// `FLOAT16`.
    Float16,
    /// `BFLOAT16`.
    BFloat16,
    /// `INT8`.
    Int8,
    /// `UINT8`.
    Uint8,
}

impl VectorType {
    fn keyword(self) -> &'static str {
        match self {
            VectorType::Float32 => "FLOAT32",
            VectorType::Float64 => "FLOAT64",
            VectorType::Float16 => "FLOAT16",
            VectorType::BFloat16 => "BFLOAT16",
            VectorType::Int8 => "INT8",
            VectorType::Uint8 => "UINT8",
        }
    }
}

/// The distance of a vector field, Redisson's `VectorDistParam.DistanceMetric`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DistanceMetric {
    /// `L2`.
    L2,
    /// `IP`.
    Ip,
    /// `COSINE`.
    Cosine,
}

impl DistanceMetric {
    fn keyword(self) -> &'static str {
        match self {
            DistanceMetric::L2 => "L2",
            DistanceMetric::Ip => "IP",
            DistanceMetric::Cosine => "COSINE",
        }
    }
}

/// The vector algorithm and its settings.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum VectorAlgorithm {
    /// `FLAT`, brute force, Redisson's `FlatVectorIndex`.
    Flat {
        /// `INITIAL_CAP`.
        initial_cap: Option<u64>,
        /// `BLOCK_SIZE`.
        block_size: Option<u64>,
    },
    /// `HNSW`, Redisson's `HNSWVectorIndex`.
    Hnsw {
        /// `INITIAL_CAP`.
        initial_cap: Option<u64>,
        /// `M`.
        m: Option<u64>,
        /// `EF_CONSTRUCTION`.
        ef_construction: Option<u64>,
        /// `EF_RUNTIME`.
        ef_runtime: Option<u64>,
        /// `EPSILON`.
        epsilon: Option<f64>,
    },
    /// `SVS-VAMANA`, Redisson's `SVSVamanaVectorIndex`.
    SvsVamana {
        /// `COMPRESSION`, such as `LVQ8` or `LeanVec4x8`.
        compression: Option<String>,
        /// `CONSTRUCTION_WINDOW_SIZE`.
        construction_window_size: Option<u64>,
        /// `GRAPH_MAX_DEGREE`.
        graph_max_degree: Option<u64>,
        /// `SEARCH_WINDOW_SIZE`.
        search_window_size: Option<u64>,
        /// `EPSILON`.
        epsilon: Option<f64>,
        /// `TRAINING_THRESHOLD`.
        training_threshold: Option<u64>,
        /// `LEANVEC_DIM`.
        leanvec_dim: Option<u64>,
    },
}

/// The kind of a [`Field`] and its options.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum FieldKind {
    /// `TEXT`, Redisson's `TextIndex`.
    Text {
        /// `NOSTEM`.
        no_stem: bool,
        /// `PHONETIC`.
        phonetic: Option<PhoneticMatcher>,
        /// `WEIGHT`.
        weight: Option<f64>,
        /// `WITHSUFFIXTRIE`.
        with_suffix_trie: bool,
        /// `INDEXEMPTY`.
        index_empty: bool,
    },
    /// `TAG`, Redisson's `TagIndex`.
    Tag {
        /// `CASESENSITIVE`.
        case_sensitive: bool,
        /// `SEPARATOR`.
        separator: Option<char>,
        /// `WITHSUFFIXTRIE`.
        with_suffix_trie: bool,
        /// `INDEXEMPTY`.
        index_empty: bool,
    },
    /// `NUMERIC`, Redisson's `NumericIndex`.
    Numeric,
    /// `GEO`, Redisson's `GeoIndex`.
    Geo,
    /// `GEOSHAPE`, Redisson's `GeoShapeIndex`, with its coordinate system (`FLAT` or `SPHERICAL`).
    GeoShape {
        /// `FLAT` or `SPHERICAL`.
        coordinates: Option<String>,
    },
    /// `VECTOR`, Redisson's `FlatVectorIndex`, `HNSWVectorIndex` and `SVSVamanaVectorIndex`.
    Vector {
        /// The algorithm.
        algorithm: VectorAlgorithm,
        /// `TYPE`.
        element: VectorType,
        /// `DIM`.
        dim: u64,
        /// `DISTANCE_METRIC`.
        distance: DistanceMetric,
    },
}

/// One field of an index schema, Redisson's `FieldIndex`.
#[derive(Clone, Debug, PartialEq)]
pub struct Field {
    pub(crate) name: String,
    pub(crate) alias: Option<String>,
    pub(crate) kind: FieldKind,
    pub(crate) sort: Option<SortMode>,
    pub(crate) no_index: bool,
    pub(crate) index_missing: bool,
}

impl Field {
    fn of(name: impl Into<String>, kind: FieldKind) -> Self {
        Self {
            name: name.into(),
            alias: None,
            kind,
            sort: None,
            no_index: false,
            index_missing: false,
        }
    }

    /// A `TEXT` field.
    pub fn text(name: impl Into<String>) -> Self {
        Self::of(
            name,
            FieldKind::Text {
                no_stem: false,
                phonetic: None,
                weight: None,
                with_suffix_trie: false,
                index_empty: false,
            },
        )
    }

    /// A `TAG` field.
    pub fn tag(name: impl Into<String>) -> Self {
        Self::of(
            name,
            FieldKind::Tag {
                case_sensitive: false,
                separator: None,
                with_suffix_trie: false,
                index_empty: false,
            },
        )
    }

    /// A `NUMERIC` field.
    pub fn numeric(name: impl Into<String>) -> Self {
        Self::of(name, FieldKind::Numeric)
    }

    /// A `GEO` field.
    pub fn geo(name: impl Into<String>) -> Self {
        Self::of(name, FieldKind::Geo)
    }

    /// A `GEOSHAPE` field.
    pub fn geo_shape(name: impl Into<String>) -> Self {
        Self::of(name, FieldKind::GeoShape { coordinates: None })
    }

    /// A `VECTOR` field of `dim` elements of `element` type compared by `distance`.
    pub fn vector(
        name: impl Into<String>,
        algorithm: VectorAlgorithm,
        element: VectorType,
        dim: u64,
        distance: DistanceMetric,
    ) -> Self {
        Self::of(
            name,
            FieldKind::Vector {
                algorithm,
                element,
                dim,
                distance,
            },
        )
    }

    /// The name queries use (`AS`); for JSON the field is a JSONPath and needs one.
    pub fn alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = Some(alias.into());
        self
    }

    /// Sortable (`SORTABLE`, or `SORTABLE UNF`).
    pub fn sortable(mut self, mode: SortMode) -> Self {
        self.sort = Some(mode);
        self
    }

    /// Kept for sorting but not indexed (`NOINDEX`).
    pub fn no_index(mut self) -> Self {
        self.no_index = true;
        self
    }

    /// Documents without the field can be found with `ismissing()` (`INDEXMISSING`).
    pub fn index_missing(mut self) -> Self {
        self.index_missing = true;
        self
    }

    /// A text field without stemming (`NOSTEM`); no effect on other kinds.
    pub fn no_stem(mut self) -> Self {
        if let FieldKind::Text { no_stem, .. } = &mut self.kind {
            *no_stem = true;
        }
        self
    }

    /// A text field's phonetic matcher (`PHONETIC`).
    pub fn phonetic(mut self, matcher: PhoneticMatcher) -> Self {
        if let FieldKind::Text { phonetic, .. } = &mut self.kind {
            *phonetic = Some(matcher);
        }
        self
    }

    /// A text field's weight (`WEIGHT`).
    pub fn weight(mut self, value: f64) -> Self {
        if let FieldKind::Text { weight, .. } = &mut self.kind {
            *weight = Some(value);
        }
        self
    }

    /// A text or tag field with a suffix trie (`WITHSUFFIXTRIE`).
    pub fn with_suffix_trie(mut self) -> Self {
        match &mut self.kind {
            FieldKind::Text {
                with_suffix_trie, ..
            }
            | FieldKind::Tag {
                with_suffix_trie, ..
            } => *with_suffix_trie = true,
            _ => {}
        }
        self
    }

    /// A text or tag field whose empty values are indexed (`INDEXEMPTY`).
    pub fn index_empty(mut self) -> Self {
        match &mut self.kind {
            FieldKind::Text { index_empty, .. } | FieldKind::Tag { index_empty, .. } => {
                *index_empty = true
            }
            _ => {}
        }
        self
    }

    /// A tag field compared case-sensitively (`CASESENSITIVE`).
    pub fn case_sensitive(mut self) -> Self {
        if let FieldKind::Tag { case_sensitive, .. } = &mut self.kind {
            *case_sensitive = true;
        }
        self
    }

    /// A tag field's separator (`SEPARATOR`, `,` by default).
    pub fn separator(mut self, value: char) -> Self {
        if let FieldKind::Tag { separator, .. } = &mut self.kind {
            *separator = Some(value);
        }
        self
    }

    /// A geo-shape field's coordinate system, `FLAT` or `SPHERICAL`.
    pub fn coordinates(mut self, system: impl Into<String>) -> Self {
        if let FieldKind::GeoShape { coordinates } = &mut self.kind {
            *coordinates = Some(system.into());
        }
        self
    }

    fn sort_and_flags(&self, cmd: &mut redis::Cmd, sortable: bool) {
        if sortable {
            if let Some(mode) = self.sort {
                cmd.arg("SORTABLE");
                if mode == SortMode::Unnormalized {
                    cmd.arg("UNF");
                }
            }
        }
        if self.no_index {
            cmd.arg("NOINDEX");
        }
    }

    /// Redisson's `addTextIndex`, `addTagIndex`, … : the field's part of `SCHEMA`.
    pub(crate) fn args(&self, cmd: &mut redis::Cmd) {
        cmd.arg(&self.name);
        if let Some(alias) = &self.alias {
            cmd.arg("AS").arg(alias);
        }
        match &self.kind {
            FieldKind::Text {
                no_stem,
                phonetic,
                weight,
                with_suffix_trie,
                index_empty,
            } => {
                cmd.arg("TEXT");
                if *no_stem {
                    cmd.arg("NOSTEM");
                }
                if let Some(matcher) = phonetic {
                    cmd.arg("PHONETIC").arg(matcher.keyword());
                }
                if let Some(weight) = weight {
                    cmd.arg("WEIGHT").arg(*weight);
                }
                if *with_suffix_trie {
                    cmd.arg("WITHSUFFIXTRIE");
                }
                self.sort_and_flags(cmd, true);
                if *index_empty {
                    cmd.arg("INDEXEMPTY");
                }
            }
            FieldKind::Tag {
                case_sensitive,
                separator,
                with_suffix_trie,
                index_empty,
            } => {
                cmd.arg("TAG");
                if *case_sensitive {
                    cmd.arg("CASESENSITIVE");
                }
                if let Some(separator) = separator {
                    cmd.arg("SEPARATOR").arg(separator.to_string());
                }
                if *with_suffix_trie {
                    cmd.arg("WITHSUFFIXTRIE");
                }
                self.sort_and_flags(cmd, true);
                if *index_empty {
                    cmd.arg("INDEXEMPTY");
                }
            }
            FieldKind::Numeric => {
                cmd.arg("NUMERIC");
                self.sort_and_flags(cmd, true);
            }
            FieldKind::Geo => {
                cmd.arg("GEO");
                self.sort_and_flags(cmd, true);
            }
            FieldKind::GeoShape { coordinates } => {
                cmd.arg("GEOSHAPE");
                if let Some(system) = coordinates {
                    cmd.arg(system);
                }
                self.sort_and_flags(cmd, false);
            }
            FieldKind::Vector {
                algorithm,
                element,
                dim,
                distance,
            } => {
                let mut extra: Vec<(&str, String)> = Vec::new();
                let name = match algorithm {
                    VectorAlgorithm::Flat {
                        initial_cap,
                        block_size,
                    } => {
                        push(&mut extra, "INITIAL_CAP", initial_cap);
                        push(&mut extra, "BLOCK_SIZE", block_size);
                        "FLAT"
                    }
                    VectorAlgorithm::Hnsw {
                        initial_cap,
                        m,
                        ef_construction,
                        ef_runtime,
                        epsilon,
                    } => {
                        push(&mut extra, "INITIAL_CAP", initial_cap);
                        push(&mut extra, "M", m);
                        push(&mut extra, "EF_CONSTRUCTION", ef_construction);
                        push(&mut extra, "EF_RUNTIME", ef_runtime);
                        push(&mut extra, "EPSILON", epsilon);
                        "HNSW"
                    }
                    VectorAlgorithm::SvsVamana {
                        compression,
                        construction_window_size,
                        graph_max_degree,
                        search_window_size,
                        epsilon,
                        training_threshold,
                        leanvec_dim,
                    } => {
                        push(&mut extra, "COMPRESSION", compression);
                        push(
                            &mut extra,
                            "CONSTRUCTION_WINDOW_SIZE",
                            construction_window_size,
                        );
                        push(&mut extra, "GRAPH_MAX_DEGREE", graph_max_degree);
                        push(&mut extra, "SEARCH_WINDOW_SIZE", search_window_size);
                        push(&mut extra, "EPSILON", epsilon);
                        push(&mut extra, "TRAINING_THRESHOLD", training_threshold);
                        push(&mut extra, "LEANVEC_DIM", leanvec_dim);
                        "SVS-VAMANA"
                    }
                };
                // Redisson's `getCount() * 2`: the attribute names and values after the count.
                cmd.arg("VECTOR").arg(name).arg((3 + extra.len()) * 2);
                cmd.arg("TYPE")
                    .arg(element.keyword())
                    .arg("DIM")
                    .arg(*dim)
                    .arg("DISTANCE_METRIC")
                    .arg(distance.keyword());
                for (key, value) in extra {
                    cmd.arg(key).arg(value);
                }
                self.sort_and_flags(cmd, false);
            }
        }
        if self.index_missing {
            cmd.arg("INDEXMISSING");
        }
    }
}

fn push<T: ToString>(
    extra: &mut Vec<(&'static str, String)>,
    key: &'static str,
    value: &Option<T>,
) {
    if let Some(value) = value {
        extra.push((key, value.to_string()));
    }
}
