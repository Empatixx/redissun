//! Tests of `Search`, Redisson's `RSearch`, on `redis:8.10-alpine`. Ported from Redisson 4.8.0 `RedissonSearchTest`
//! (`redisson_<snake_case>`). The tests share one server, so each uses its own index names and key prefixes, and
//! checks "contains" where Redisson checks a whole empty server.

mod common;

use common::{redis810_client, unique};
use futures::TryStreamExt;
use redissun::search::{
    AggregationOptions, Bound, Combine, DistanceMetric, Field, GroupBy, HybridQuery, IndexOptions,
    IndexType, QueryOptions, Reducer, SortMode, SortOrder, VectorAlgorithm, VectorSearch,
    VectorType,
};
use redissun::{Client, Error, Search, StringCodec};
use std::collections::HashSet;
use std::time::Duration;

async fn setup() -> (Client, Search, String) {
    let client = redis810_client().await;
    let search = client.search();
    (client, search, unique("s"))
}

async fn hset(client: &Client, key: &str, fields: &[(&str, &str)]) {
    let map = client
        .with_codec(StringCodec)
        .hash_map::<String, String>(key.to_string());
    for (f, v) in fields {
        map.insert(*f, *v).await.unwrap();
    }
}

async fn json_set(client: &Client, key: &str, json: &str) {
    let _: () = client
        .script()
        .eval("redis.call('JSON.SET', KEYS[1], '$', ARGV[1])")
        .key(key)
        .arg_bytes(json.to_string())
        .await
        .unwrap();
}

async fn indexed(search: &Search, index: &str) {
    for _ in 0..100 {
        if !search.info(index).await.unwrap().indexing {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{index} kept indexing");
}

fn hash(prefix: &str) -> IndexOptions {
    IndexOptions::new().on(IndexType::Hash).prefix([prefix])
}

fn json(prefix: &str) -> IndexOptions {
    IndexOptions::new().on(IndexType::Json).prefix([prefix])
}

fn row_set(rows: &[Vec<(String, bytes::Bytes)>]) -> HashSet<Vec<(String, String)>> {
    rows.iter()
        .map(|row| {
            let mut r: Vec<(String, String)> = row
                .iter()
                .map(|(k, v)| (k.clone(), String::from_utf8_lossy(v).into_owned()))
                .collect();
            r.sort();
            r
        })
        .collect()
}

fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> = items
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect();
    v.sort();
    v
}

#[tokio::test]
async fn redisson_search_with_param() {
    let (_, s, id) = setup().await;
    let err = s
        .search(
            &format!("{id}:idx"),
            "*",
            &QueryOptions::new()
                .returns("arr", None)
                .returns("val", None)
                .param("12", "323"),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Config(_)), "{err}");
}

#[tokio::test]
async fn redisson_search_with_param2() {
    let (client, s, id) = setup().await;
    let prefix = format!("{id}:shape:");
    for (n, doc) in [
        (
            1,
            r#"{"name": "Green Square", "geom": "POLYGON ((1 1, 1 3, 3 3, 3 1, 1 1))"}"#,
        ),
        (
            2,
            r#"{"name": "Red Rectangle", "geom": "POLYGON ((2 2.5, 2 3.5, 3.5 3.5, 3.5 2.5, 2 2.5))"}"#,
        ),
        (
            3,
            r#"{"name": "Blue Triangle", "geom": "POLYGON ((3.5 1, 3.75 2, 4 1, 3.5 1))"}"#,
        ),
        (4, r#"{"name": "Purple Point", "geom": "POINT (2 2)"}"#),
    ] {
        json_set(&client, &format!("{prefix}{n}"), doc).await;
    }
    let index = format!("{id}:geomidx");
    s.create_index(
        &index,
        &json(&prefix),
        &[
            Field::text("$.name").alias("name"),
            Field::geo_shape("$.geom").alias("geom").coordinates("FLAT"),
        ],
    )
    .await
    .unwrap();
    indexed(&s, &index).await;
    let r = s
        .search(
            &index,
            "(-@name:(Green Square) @geom:[WITHIN $qshape])",
            &QueryOptions::new()
                .param("qshape", "POLYGON ((1 1, 1 3, 3 3, 3 1, 1 1))")
                .returns("name", None)
                .dialect(2),
        )
        .await
        .unwrap();
    assert_eq!(r.total, 1);
}

#[tokio::test]
async fn redisson_search_no_content() {
    let (client, s, id) = setup().await;
    let prefix = format!("{id}:doc:");
    hset(
        &client,
        &format!("{prefix}1"),
        &[("t1", "name1"), ("t2", "name2")],
    )
    .await;
    let index = format!("{id}:idx");
    s.create_index(
        &index,
        &hash(&prefix),
        &[Field::text("t1"), Field::text("t2")],
    )
    .await
    .unwrap();
    indexed(&s, &index).await;
    let r = s
        .search(&index, "*", &QueryOptions::new().no_content())
        .await
        .unwrap();
    assert_eq!(r.total, 1);
    assert!(r.documents[0].attributes.is_empty());
    assert_eq!(r.documents[0].id, format!("{prefix}1"));
}

async fn hello_world(client: &Client, s: &Search, id: &str) -> String {
    let prefix = format!("{id}:doc:");
    hset(
        client,
        &format!("{prefix}1"),
        &[("t1", "hello"), ("t2", "world")],
    )
    .await;
    hset(
        client,
        &format!("{prefix}2"),
        &[("t1", "goodbye"), ("t2", "world")],
    )
    .await;
    let index = format!("{id}:idx");
    s.create_index(
        &index,
        &hash(&prefix),
        &[Field::text("t1"), Field::text("t2")],
    )
    .await
    .unwrap();
    indexed(s, &index).await;
    index
}

#[tokio::test]
async fn redisson_profile_search() {
    let (client, s, id) = setup().await;
    let index = hello_world(&client, &s, &id).await;
    let r = s
        .profile_search(&index, "hello", &QueryOptions::new(), false)
        .await
        .unwrap();
    assert_eq!(r.result.total, 1);
    assert_eq!(r.result.documents.len(), 1);
    assert_eq!(r.result.documents[0].id, format!("{id}:doc:1"));
    assert!(!r.profile.is_null());
    let limited = s
        .profile_search(&index, "world", &QueryOptions::new(), true)
        .await
        .unwrap();
    assert_eq!(limited.result.total, 2);
    assert!(!limited.profile.is_null());
}

async fn orgs(client: &Client, s: &Search, id: &str, docs: usize, distinct: usize) -> String {
    let prefix = format!("{id}:doc:");
    for i in 0..docs {
        hset(
            client,
            &format!("{prefix}{i}"),
            &[
                ("org", &format!("org_{}", i % distinct)),
                ("value", &i.to_string()),
            ],
        )
        .await;
    }
    let index = format!("{id}:orgs");
    s.create_index(
        &index,
        &hash(&prefix),
        &[Field::tag("org"), Field::numeric("value")],
    )
    .await
    .unwrap();
    indexed(s, &index).await;
    index
}

#[tokio::test]
async fn redisson_profile_aggregate() {
    let (client, s, id) = setup().await;
    let index = orgs(&client, &s, &id, 6, 3).await;
    let options = AggregationOptions::new()
        .group_by(GroupBy::new(["@org"]).reduce(Reducer::count().alias("cnt")));
    let r = s
        .profile_aggregate(&index, "*", &options, false)
        .await
        .unwrap();
    assert_eq!(r.result.rows.len(), 3);
    assert!(!r.profile.is_null());
    let limited = s
        .profile_aggregate(&index, "*", &options, true)
        .await
        .unwrap();
    assert_eq!(limited.result.rows.len(), 3);
}

#[tokio::test]
async fn redisson_aggregate_cursor_read_returns_rows() {
    let (client, s, id) = setup().await;
    let index = orgs(&client, &s, &id, 10, 5).await;
    let options = AggregationOptions::new()
        .group_by(
            GroupBy::new(["@org"])
                .reduce(Reducer::count().alias("cnt"))
                .reduce(Reducer::sum("@value").alias("total")),
        )
        .with_cursor(Some(1), None);
    let first = s.aggregate(&index, "*", &options).await.unwrap();
    let mut rows = first.rows.clone();
    let mut cursor = first.cursor;
    while let Some(c) = cursor {
        let page = s.read_cursor(&index, c, Some(1)).await.unwrap();
        cursor = page.cursor;
        rows.extend(page.rows);
    }
    assert_eq!(rows.len(), 5);
}

#[tokio::test]
async fn redisson_map_aggregate_with_cursor() {
    let (client, s, id) = setup().await;
    let prefix = format!("{id}:doc:");
    hset(
        &client,
        &format!("{prefix}1"),
        &[("t1", "name1"), ("t2", "name2")],
    )
    .await;
    hset(
        &client,
        &format!("{prefix}2"),
        &[("t1", "name3"), ("t2", "name4")],
    )
    .await;
    let index = format!("{id}:idx");
    s.create_index(
        &index,
        &hash(&prefix).stopwords(std::iter::empty::<String>()),
        &[Field::text("t1"), Field::text("t2")],
    )
    .await
    .unwrap();
    indexed(&s, &index).await;
    let expected: HashSet<_> = [
        pairs(&[("t1", "name1"), ("t2", "name2")]),
        pairs(&[("t1", "name3"), ("t2", "name4")]),
    ]
    .into_iter()
    .collect();
    let r = s
        .aggregate(
            &index,
            "*",
            &AggregationOptions::new()
                .with_cursor(None, None)
                .load(["t1", "t2"]),
        )
        .await
        .unwrap();
    assert_eq!(r.total, 2);
    assert_eq!(r.cursor, None);
    assert_eq!(row_set(&r.rows), expected);
    let r3 = s
        .aggregate(
            &index,
            "*",
            &AggregationOptions::new()
                .with_cursor(Some(1), None)
                .load(["t1", "t2"]),
        )
        .await
        .unwrap();
    assert_eq!(r3.rows.len(), 1);
    let cursor = r3.cursor.expect("a cursor for the second row");
    let r2 = s.read_cursor(&index, cursor, None).await.unwrap();
    assert_eq!(r2.rows.len(), 1);
    assert_ne!(r3.rows, r2.rows);
    assert!(expected.contains(&row_set(&r2.rows).into_iter().next().unwrap()));
    if let Some(cursor) = r2.cursor {
        s.del_cursor(&index, cursor).await.unwrap();
    }
}

#[tokio::test]
async fn redisson_iterable_aggregate() {
    let (client, s, id) = setup().await;
    let prefix = format!("{id}:doc:");
    let map_client = client.with_codec(StringCodec);
    for i in 0..1000 {
        map_client
            .hash_map::<String, String>(format!("{prefix}{i}"))
            .insert("t1", &format!("name{i}"))
            .await
            .unwrap();
    }
    let index = format!("{id}:idx");
    s.create_index(&index, &hash(&prefix), &[Field::text("t1")])
        .await
        .unwrap();
    indexed(&s, &index).await;
    let rows: Vec<_> = s
        .aggregate_stream(
            &index,
            "*",
            &AggregationOptions::new()
                .with_cursor(Some(100), Some(Duration::from_secs(10)))
                .group_by(GroupBy::new(["@t1"]).reduce(Reducer::count().alias("count"))),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(rows.len(), 1000);
    assert!(rows
        .iter()
        .all(|row| row.iter().any(|(k, v)| k == "count" && v.as_ref() == b"1")));
}

#[tokio::test]
async fn redisson_expression() {
    let (_, s, id) = setup().await;
    let index = format!("{id}:idx");
    s.create_index(
        &index,
        &hash(&format!("{id}:doc:")),
        &[Field::text("t1"), Field::text("t2")],
    )
    .await
    .unwrap();
    s.aggregate(
        &index,
        "*",
        &AggregationOptions::new()
            .load(["$.location", "as", "location", "$.*", "as", "$"])
            .apply("geodistance(@location, 1, 2)", "dist")
            .limit(0, 1000),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn redisson_info_and_prefixes() {
    let (_, s, id) = setup().await;
    let index = format!("{id}:idx");
    s.create_index(
        &index,
        &hash(&format!("{id}:myprefix:")),
        &[Field::text("t1"), Field::text("t2")],
    )
    .await
    .unwrap();
    let info = s.info(&index).await.unwrap();
    assert_eq!(info.name, index);
    assert_eq!(info.attributes, ["t1", "t2"]);
    let definition = info.raw.get("index_definition").expect("index_definition");
    let text = definition.to_string();
    assert!(text.contains(&format!("{id}:myprefix:")), "{text}");
}

#[tokio::test]
async fn redisson_has_index() {
    let (_, s, id) = setup().await;
    let index = format!("{id}:idx");
    s.create_index(&index, &hash(&format!("{id}:doc:")), &[Field::text("t1")])
        .await
        .unwrap();
    assert!(s.has_index(&index).await.unwrap());
    assert!(!s.has_index(&format!("{id}:idx_not_exists")).await.unwrap());
}

async fn two_docs(client: &Client, s: &Search, id: &str) -> String {
    let prefix = format!("{id}:doc:");
    hset(
        client,
        &format!("{prefix}1"),
        &[("t1", "name1"), ("t2", "name2")],
    )
    .await;
    hset(
        client,
        &format!("{prefix}2"),
        &[("t1", "name3"), ("t2", "name4")],
    )
    .await;
    let index = format!("{id}:idx");
    s.create_index(
        &index,
        &hash(&prefix),
        &[Field::text("t1"), Field::text("t2")],
    )
    .await
    .unwrap();
    indexed(s, &index).await;
    index
}

#[tokio::test]
async fn redisson_sort_and_map_aggregate() {
    let (client, s, id) = setup().await;
    let index = two_docs(&client, &s, &id).await;
    let expected: HashSet<_> = [
        pairs(&[("t1", "name1"), ("t2", "name2")]),
        pairs(&[("t1", "name3"), ("t2", "name4")]),
    ]
    .into_iter()
    .collect();
    let sorted = s
        .aggregate(
            &index,
            "*",
            &AggregationOptions::new()
                .load(["t1", "t2"])
                .sort_by("@t1", SortOrder::Asc),
        )
        .await
        .unwrap();
    assert_eq!(sorted.total, 2);
    assert_eq!(sorted.cursor, None);
    assert_eq!(row_set(&sorted.rows), expected);
    let plain = s
        .aggregate(&index, "*", &AggregationOptions::new().load(["t1", "t2"]))
        .await
        .unwrap();
    assert_eq!(row_set(&plain.rows), expected);
}

#[tokio::test]
async fn redisson_group_by() {
    let (client, s, id) = setup().await;
    let index = two_docs(&client, &s, &id).await;
    let r = s
        .aggregate(
            &index,
            "*",
            &AggregationOptions::new()
                .load(["t1", "t2"])
                .group_by(GroupBy::new(["@t1"])),
        )
        .await
        .unwrap();
    assert_eq!(r.total, 2);
    let expected: HashSet<_> = [pairs(&[("t1", "name1")]), pairs(&[("t1", "name3")])]
        .into_iter()
        .collect();
    assert_eq!(row_set(&r.rows), expected);
    let r2 = s
        .aggregate(
            &index,
            "*",
            &AggregationOptions::new().load(["t1", "t2"]).group_by(
                GroupBy::new(["@t1"])
                    .reduce(Reducer::count().alias("count"))
                    .reduce(Reducer::min("@t1").alias("min")),
            ),
        )
        .await
        .unwrap();
    let expected2: HashSet<_> = [
        pairs(&[("t1", "name1"), ("count", "1"), ("min", "inf")]),
        pairs(&[("t1", "name3"), ("count", "1"), ("min", "inf")]),
    ]
    .into_iter()
    .collect();
    assert_eq!(row_set(&r2.rows), expected2);
}

#[tokio::test]
async fn redisson_list_indexes_and_drop() {
    let (_, s, id) = setup().await;
    let (a, b) = (format!("{id}:idx:1"), format!("{id}:idx:2"));
    for index in [&a, &b] {
        s.create_index(index, &hash(&format!("{id}:doc:")), &[Field::text("t1")])
            .await
            .unwrap();
    }
    let all = s.indexes().await.unwrap();
    assert!(all.contains(&a) && all.contains(&b), "{all:?}");
    s.drop_index(&a).await.unwrap();
    s.drop_index_and_documents(&b).await.unwrap();
    let all = s.indexes().await.unwrap();
    assert!(!all.contains(&a) && !all.contains(&b));
}

#[tokio::test]
async fn redisson_alias_list() {
    let (_, s, id) = setup().await;
    let index = format!("{id}:idx:1");
    s.create_index(&index, &hash(&format!("{id}:doc:")), &[Field::text("t1")])
        .await
        .unwrap();
    assert!(s.aliases(&index).await.unwrap().is_empty());
    let (a1, a2) = (format!("{id}:alias1"), format!("{id}:alias2"));
    s.add_alias(&a1, &index).await.unwrap();
    s.add_alias(&a2, &index).await.unwrap();
    let mut aliases = s.aliases(&index).await.unwrap();
    aliases.sort();
    assert_eq!(aliases, [a1.clone(), a2.clone()]);
    s.del_alias(&a1).await.unwrap();
    assert_eq!(s.aliases(&index).await.unwrap(), [a2.as_str()]);
    let other = format!("{id}:idx:2");
    s.create_index(&other, &hash(&format!("{id}:x:")), &[Field::text("t1")])
        .await
        .unwrap();
    s.update_alias(&a2, &other).await.unwrap();
    assert_eq!(s.aliases(&other).await.unwrap(), [a2]);
}

#[tokio::test]
async fn redisson_json_aggregate_and_search() {
    let (client, s, id) = setup().await;
    let prefix = format!("{id}:doc:");
    json_set(
        &client,
        &format!("{prefix}1"),
        r#"[{"arr": [1, 2, 3]}, {"val": "hello"}, {"val": "world"}]"#,
    )
    .await;
    let index = format!("{id}:idx");
    s.create_index(
        &index,
        &json(&prefix),
        &[
            Field::numeric("$..arr").alias("arr"),
            Field::text("$..val").alias("val"),
        ],
    )
    .await
    .unwrap();
    indexed(&s, &index).await;
    let agg = s
        .aggregate(&index, "*", &AggregationOptions::new().load(["arr", "val"]))
        .await
        .unwrap();
    assert_eq!(agg.total, 1);
    assert_eq!(
        row_set(&agg.rows),
        [pairs(&[("arr", "[1,2,3]"), ("val", "hello")])]
            .into_iter()
            .collect()
    );
    let found = s
        .search(
            &index,
            "*",
            &QueryOptions::new()
                .returns("arr", None)
                .returns("val", None),
        )
        .await
        .unwrap();
    assert_eq!(found.total, 1);
    let doc = &found.documents[0];
    assert_eq!(doc.id, format!("{prefix}1"));
    assert_eq!(doc.get("arr"), Some("[1,2,3]"));
    assert_eq!(doc.get("val"), Some("hello"));
    let dialect3 = s
        .search(
            &index,
            "*",
            &QueryOptions::new()
                .returns("arr", None)
                .returns("val", None)
                .param("12", "323")
                .dialect(3),
        )
        .await
        .unwrap();
    assert_eq!(dialect3.documents[0].get("arr"), Some("[[1,2,3]]"));
    assert_eq!(
        dialect3.documents[0].get("val"),
        Some(r#"["hello","world"]"#)
    );
}

#[tokio::test]
async fn redisson_map_search() {
    let (client, s, id) = setup().await;
    let index = two_docs(&client, &s, &id).await;
    let r = s
        .search(
            &index,
            "*",
            &QueryOptions::new().returns("t1", None).returns("t2", None),
        )
        .await
        .unwrap();
    assert_eq!(r.total, 2);
    let docs: HashSet<_> = r
        .documents
        .iter()
        .map(|d| {
            let mut a: Vec<(String, String)> = d
                .attributes
                .iter()
                .map(|(k, v)| (k.clone(), String::from_utf8_lossy(v).into_owned()))
                .collect();
            a.sort();
            a
        })
        .collect();
    assert_eq!(
        docs,
        [
            pairs(&[("t1", "name1"), ("t2", "name2")]),
            pairs(&[("t1", "name3"), ("t2", "name4")])
        ]
        .into_iter()
        .collect()
    );
}

// Own: the query options that change the reply's shape, and the numeric filter.
#[tokio::test]
async fn scores_sort_keys_limits_and_filters() {
    let (client, s, id) = setup().await;
    let prefix = format!("{id}:doc:");
    for i in 0..5 {
        hset(
            &client,
            &format!("{prefix}{i}"),
            &[("title", "redis search"), ("year", &(2020 + i).to_string())],
        )
        .await;
    }
    let index = format!("{id}:idx");
    s.create_index(
        &index,
        &hash(&prefix),
        &[
            Field::text("title"),
            Field::numeric("year").sortable(SortMode::Normalized),
        ],
    )
    .await
    .unwrap();
    indexed(&s, &index).await;
    let r = s
        .search(
            &index,
            "redis",
            &QueryOptions::new()
                .with_scores()
                .with_sort_keys()
                .sort_by("year", Some(SortOrder::Desc), false)
                .numeric_filter("year", Bound::Inclusive(2021.0), Bound::Exclusive(2024.0))
                .limit(0, 2),
        )
        .await
        .unwrap();
    assert_eq!(r.total, 3);
    assert_eq!(r.documents.len(), 2);
    assert!(r
        .documents
        .iter()
        .all(|d| d.score.is_some() && d.sort_key.is_some()));
    assert_eq!(r.documents[0].get("year"), Some("2023"));
    let unbounded = s
        .search(
            &index,
            "*",
            &QueryOptions::new().no_content().numeric_filter(
                "year",
                Bound::Unbounded,
                Bound::Inclusive(2021.0),
            ),
        )
        .await
        .unwrap();
    assert_eq!(unbounded.total, 2);
}

#[tokio::test]
async fn redisson_spellcheck() {
    let (_, s, id) = setup().await;
    let index = format!("{id}:idx");
    s.create_index(&index, &hash(&format!("{id}:doc:")), &[Field::text("t1")])
        .await
        .unwrap();
    let dict = format!("{id}:name");
    assert_eq!(s.dict_add(&dict, &["hockey", "stik"]).await.unwrap(), 2);
    assert_eq!(s.dict_dump(&dict).await.unwrap(), ["hockey", "stik"]);
    let res = s
        .spellcheck(
            &index,
            "Hocke sti",
            &redissun::search::SpellcheckOptions::new()
                .include(&dict, std::iter::empty::<String>()),
        )
        .await
        .unwrap();
    assert_eq!(
        res,
        [
            ("hocke".to_string(), vec![("hockey".to_string(), 0.0)]),
            ("sti".to_string(), vec![("stik".to_string(), 0.0)])
        ]
    );
    let empty = s
        .spellcheck(
            &index,
            "Hocke sti",
            &redissun::search::SpellcheckOptions::new(),
        )
        .await
        .unwrap();
    assert!(empty.iter().all(|(_, suggestions)| suggestions.is_empty()));
    assert_eq!(s.dict_del(&dict, &["stik", "none"]).await.unwrap(), 1);
}

fn vec4() -> VectorType {
    VectorType::Float32
}

#[tokio::test]
async fn redisson_vector_flat_hnsw_and_svs() {
    let (client, s, id) = setup().await;
    let prefix = format!("{id}:doc:");
    json_set(
        &client,
        &format!("{prefix}1"),
        r#"{"vector": [1.0, 2.0, 3.0, 4.0], "content": "test_content"}"#,
    )
    .await;
    let index = format!("{id}:vec");
    s.create_index(
        &index,
        &json(&prefix),
        &[
            Field::vector(
                "$.vector",
                VectorAlgorithm::Flat {
                    initial_cap: None,
                    block_size: None,
                },
                vec4(),
                4,
                DistanceMetric::Cosine,
            )
            .alias("vector"),
            Field::vector(
                "$.vector",
                VectorAlgorithm::Hnsw {
                    initial_cap: None,
                    m: Some(16),
                    ef_construction: None,
                    ef_runtime: None,
                    epsilon: None,
                },
                vec4(),
                4,
                DistanceMetric::Cosine,
            )
            .alias("vector2"),
            Field::text("$.content").alias("content"),
        ],
    )
    .await
    .unwrap();
    indexed(&s, &index).await;
    let r = s
        .search(
            &index,
            "*",
            &QueryOptions::new()
                .returns("vector", Some("vector11"))
                .returns("vector2", Some("vector22")),
        )
        .await
        .unwrap();
    assert_eq!(r.total, 1);
    assert!(r.documents[0].get("vector11").is_some());
    let svs = format!("{id}:svs");
    s.create_index(
        &svs,
        &json(&prefix),
        &[Field::vector(
            "$.vector",
            VectorAlgorithm::SvsVamana {
                compression: None,
                construction_window_size: None,
                graph_max_degree: None,
                search_window_size: None,
                epsilon: None,
                training_threshold: None,
                leanvec_dim: None,
            },
            vec4(),
            4,
            DistanceMetric::Cosine,
        )
        .alias("vector1")],
    )
    .await
    .unwrap();
    indexed(&s, &svs).await;
    let r = s
        .search(
            &svs,
            "*",
            &QueryOptions::new().returns("vector1", Some("vector11")),
        )
        .await
        .unwrap();
    assert_eq!(r.total, 1);
}

#[tokio::test]
async fn redisson_field_tag_and_text() {
    let (_, s, id) = setup().await;
    s.create_index(
        &format!("{id}:tag"),
        &json(&format!("{id}:items")),
        &[Field::tag("$.name")
            .case_sensitive()
            .with_suffix_trie()
            .no_index()
            .separator('a')
            .sortable(SortMode::Normalized)
            .alias("name")],
    )
    .await
    .unwrap();
    s.create_index(
        &format!("{id}:text"),
        &json(&format!("{id}:items")),
        &[Field::text("$.name")
            .no_stem()
            .no_index()
            .sortable(SortMode::Normalized)
            .alias("name")],
    )
    .await
    .unwrap();
    assert!(matches!(
        s.create_index(&format!("{id}:none"), &IndexOptions::new(), &[])
            .await,
        Err(Error::Config(_))
    ));
}

#[tokio::test]
async fn redisson_synonyms() {
    let (_, s, id) = setup().await;
    let index = format!("{id}:idx");
    s.create_index(&index, &hash(&format!("{id}:doc:")), &[Field::text("t1")])
        .await
        .unwrap();
    s.update_synonyms(&index, "group1", &["d", "dd", "df"])
        .await
        .unwrap();
    s.update_synonyms(&index, "group2", &["dd"]).await.unwrap();
    let mut r = s.synonyms(&index).await.unwrap();
    r.sort();
    for (_, groups) in r.iter_mut() {
        groups.sort();
    }
    assert_eq!(
        r,
        [
            ("d".to_string(), vec!["group1".to_string()]),
            (
                "dd".to_string(),
                vec!["group1".to_string(), "group2".to_string()]
            ),
            ("df".to_string(), vec!["group1".to_string()]),
        ]
    );
}

#[tokio::test]
async fn alter_and_config() {
    let (client, s, id) = setup().await;
    let index = two_docs(&client, &s, &id).await;
    s.alter(&index, false, &[Field::tag("t3")]).await.unwrap();
    assert_eq!(s.info(&index).await.unwrap().attributes, ["t1", "t2", "t3"]);
    let config = s.config("TIMEOUT").await.unwrap();
    assert!(
        config.iter().any(|(name, _)| name == "TIMEOUT"),
        "{config:?}"
    );
}

fn floats(values: &[f32]) -> bytes::Bytes {
    values
        .iter()
        .flat_map(|f| f.to_le_bytes())
        .collect::<Vec<u8>>()
        .into()
}

async fn products(client: &Client, s: &Search, id: &str) -> String {
    let prefix = format!("{id}:product:");
    json_set(
        client,
        &format!("{prefix}1"),
        r#"{"name": "laptop", "description": "powerful laptop for developers", "price": 1299.99, "category": "tech", "embedding": [0.1, 0.2, 0.3, 0.4]}"#,
    )
    .await;
    json_set(
        client,
        &format!("{prefix}2"),
        r#"{"name": "desktop computer", "description": "high performance desktop", "price": 1899.99, "category": "tech", "embedding": [0.2, 0.3, 0.4, 0.5]}"#,
    )
    .await;
    let index = format!("{id}:hybrid");
    s.create_index(
        &index,
        &json(&prefix),
        &[
            Field::text("$.name").alias("name"),
            Field::text("$.description").alias("description"),
            Field::numeric("$.price")
                .alias("price")
                .sortable(SortMode::Normalized),
            Field::tag("$.category").alias("category"),
            Field::vector(
                "$.embedding",
                VectorAlgorithm::Flat {
                    initial_cap: None,
                    block_size: None,
                },
                VectorType::Float32,
                4,
                DistanceMetric::Cosine,
            )
            .alias("embedding"),
        ],
    )
    .await
    .unwrap();
    indexed(s, &index).await;
    index
}

fn keys(result: &redissun::search::HybridResult) -> HashSet<String> {
    result
        .rows
        .iter()
        .filter_map(|row| {
            row.iter()
                .find(|(k, _)| k == "__key")
                .map(|(_, v)| String::from_utf8_lossy(v).into_owned())
        })
        .collect()
}

#[tokio::test]
async fn redisson_hybrid_search_basic_knn_and_combines() {
    let (client, s, id) = setup().await;
    let index = products(&client, &s, &id).await;
    let both: HashSet<String> = [format!("{id}:product:1"), format!("{id}:product:2")]
        .into_iter()
        .collect();
    let query = |q: &str| {
        HybridQuery::new(q, "@embedding", "$vec")
            .param("vec", floats(&[0.1, 0.2, 0.3, 0.4]))
            .limit(0, 10)
    };
    let knn = VectorSearch::Knn {
        k: 10,
        ef_runtime: None,
        distance_alias: None,
        shard_k_ratio: None,
    };
    let basic = s
        .hybrid_search(&index, &query("laptop").vector_search(knn.clone()))
        .await
        .unwrap();
    assert_eq!(keys(&basic), both);
    let similarity = s.hybrid_search(&index, &query("laptop")).await.unwrap();
    assert!(!similarity.rows.is_empty());
    let range = s
        .hybrid_search(
            &index,
            &query("laptop").vector_search(VectorSearch::Range {
                radius: 1.0,
                // `EPSILON` belongs to HNSW; the index is FLAT, as in Redisson's range test.
                epsilon: None,
            }),
        )
        .await
        .unwrap();
    assert_eq!(keys(&range), both);
    let rrf = s
        .hybrid_search(
            &index,
            &query("laptop")
                .vector_search(knn.clone())
                .combine(Combine::Rrf {
                    constant: Some(60.0),
                    window: Some(20),
                    score_alias: Some("fused".into()),
                }),
        )
        .await
        .unwrap();
    assert_eq!(keys(&rrf), both);
    let linear = s
        .hybrid_search(
            &index,
            &query("laptop").vector_search(knn).combine(Combine::Linear {
                alpha: Some(0.7),
                beta: Some(0.3),
                window: None,
                score_alias: None,
            }),
        )
        .await
        .unwrap();
    assert_eq!(keys(&linear), both);
}

// Own: a range with `EPSILON`, which the server takes only for an HNSW (or SVS-VAMANA) field, not for FLAT.
#[tokio::test]
async fn hybrid_range_with_epsilon_on_hnsw() {
    let (client, s, id) = setup().await;
    products(&client, &s, &id).await;
    let index = format!("{id}:hnsw");
    s.create_index(
        &index,
        &json(&format!("{id}:product:")),
        &[
            Field::text("$.name").alias("name"),
            Field::vector(
                "$.embedding",
                VectorAlgorithm::Hnsw {
                    initial_cap: None,
                    m: None,
                    ef_construction: None,
                    ef_runtime: None,
                    epsilon: None,
                },
                VectorType::Float32,
                4,
                DistanceMetric::Cosine,
            )
            .alias("embedding"),
        ],
    )
    .await
    .unwrap();
    indexed(&s, &index).await;
    let range = s
        .hybrid_search(
            &index,
            &HybridQuery::new("laptop", "@embedding", "$vec")
                .param("vec", floats(&[0.1, 0.2, 0.3, 0.4]))
                .vector_search(VectorSearch::Range {
                    radius: 1.0,
                    epsilon: Some(0.01),
                })
                .limit(0, 10),
        )
        .await
        .unwrap();
    assert_eq!(
        keys(&range),
        [format!("{id}:product:1"), format!("{id}:product:2")]
            .into_iter()
            .collect()
    );
}

#[tokio::test]
async fn redisson_hybrid_search_options() {
    let (client, s, id) = setup().await;
    let index = products(&client, &s, &id).await;
    let base = || {
        HybridQuery::new("laptop", "@embedding", "$vec")
            .param("vec", floats(&[0.1, 0.2, 0.3, 0.4]))
            .vector_search(VectorSearch::Knn {
                k: 5,
                ef_runtime: None,
                distance_alias: None,
                shard_k_ratio: None,
            })
            .limit(0, 5)
    };
    let loaded = s
        .hybrid_search(
            &index,
            &base()
                .load(["@name", "@price"])
                .apply("@price * 0.9", "discounted")
                .sort_by("@price", Some(SortOrder::Desc))
                .timeout(Duration::from_secs(5))
                .scorer("BM25")
                .query_score_alias("text_score")
                .vector_filter("@price:[0 2000]"),
        )
        .await
        .unwrap();
    assert!(!loaded.rows.is_empty());
    assert!(loaded.rows[0].iter().any(|(k, _)| k == "discounted"));
    let grouped = s
        .hybrid_search(
            &index,
            &base()
                .load(["@category"])
                .group_by(GroupBy::new(["@category"]).reduce(Reducer::count().alias("count"))),
        )
        .await
        .unwrap();
    assert_eq!(grouped.rows.len(), 1);
    let filtered = s
        .hybrid_search(
            &index,
            &base()
                .load(["@price"])
                .post_filter("@price > 1500")
                .no_sort(),
        )
        .await
        .unwrap();
    assert_eq!(filtered.rows.len(), 1);
}

#[tokio::test]
async fn redis_7_has_no_search() {
    let s = common::client().await.search();
    assert!(matches!(s.indexes().await, Err(Error::Unsupported(_))));
}
