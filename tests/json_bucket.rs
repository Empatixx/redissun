//! Tests of `JsonBucket` and `JsonBuckets`, Redisson's `RJsonBucket` and `RJsonBuckets`, on `redis:8.10-alpine`.
//! Ported from Redisson 4.8.0 `RedissonJsonBucketTest` and `RedissonJsonBucketsTest` (`redisson_<snake_case>`); each
//! parameterized test runs once, since redissun has one JSON encoding.

mod common;

use common::{redis810_client, unique};
use redissun::json_bucket::{Fpha, JsonType};
use redissun::{Error, JsonBucket, Object};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Default)]
struct NestedType {
    #[serde(skip_serializing_if = "Option::is_none")]
    value2: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    values: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Default)]
struct TestType {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    kind: Option<NestedType>,
}

fn named(name: &str) -> TestType {
    TestType {
        name: Some(name.into()),
        kind: None,
    }
}

fn values(values: &[&str]) -> NestedType {
    NestedType {
        values: Some(values.iter().map(|v| v.to_string()).collect()),
        ..NestedType::default()
    }
}

fn with_values(v: &[&str]) -> TestType {
    TestType {
        name: None,
        kind: Some(values(v)),
    }
}

async fn bucket<V>(name: &str) -> JsonBucket<V> {
    redis810_client().await.json_bucket(name.to_string())
}

#[tokio::test]
async fn redisson_compare_and_set_update() {
    let b: JsonBucket<Value> = bucket(&unique("json")).await;
    b.set(&json!({"foo": false, "bar": true})).await.unwrap();
    assert!(b
        .compare_and_set_path::<Value>("$.foo", Some(&json!(false)), None)
        .await
        .unwrap());
    assert!(b.exists().await.unwrap());
    assert_eq!(b.get().await.unwrap(), Some(json!({"bar": true})));
}

#[tokio::test]
async fn redisson_type() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&named("name1")).await.unwrap();
    assert_eq!(b.json_type().await.unwrap(), Some(JsonType::Object));
    assert_eq!(
        b.json_type_path("name").await.unwrap(),
        Some(JsonType::String)
    );
    let missing: JsonBucket<TestType> = bucket(&unique("json")).await;
    assert_eq!(missing.json_type().await.unwrap(), None);
    assert_eq!(missing.json_type_path("*").await.unwrap(), None);
}

#[tokio::test]
async fn redisson_increment_and_get() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&TestType {
        name: Some("name1".into()),
        kind: Some(NestedType {
            value2: Some(1.0),
            value: Some(1),
            values: Some(vec!["t1".into(), "t2".into()]),
        }),
    })
    .await
    .unwrap();
    assert_eq!(b.incr_by("type.value", 1i64).await.unwrap(), 2);
    assert_eq!(b.incr_by("type.value2", 1.0f64).await.unwrap(), 2.0);
    assert_eq!(
        b.incr_by_all("$.type.value", 3i64).await.unwrap(),
        [Some(5)]
    );
}

#[tokio::test]
async fn redisson_count_keys() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&named("name1")).await.unwrap();
    assert_eq!(b.object_len().await.unwrap(), Some(1));
    b.set_path("type", &values(&["t1", "t2"])).await.unwrap();
    assert_eq!(b.object_len().await.unwrap(), Some(2));
    assert_eq!(b.object_len_all("$.type").await.unwrap(), [Some(1)]);
}

#[tokio::test]
async fn redisson_clear() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&named("name1")).await.unwrap();
    assert_eq!(b.clear().await.unwrap(), 1);
    assert_eq!(b.get().await.unwrap().unwrap().name, None);
    b.set(&TestType {
        name: Some("name1".into()),
        kind: Some(values(&["t1", "t2", "t4"])),
    })
    .await
    .unwrap();
    assert_eq!(b.clear_path("type.values").await.unwrap(), 1);
    let cleared = b.get().await.unwrap().unwrap();
    assert_eq!(cleared.kind.unwrap().values, Some(vec![]));
}

#[tokio::test]
async fn redisson_trim() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&with_values(&["t1", "t2", "t4", "t5", "t6"]))
        .await
        .unwrap();
    assert_eq!(b.array_trim("type.values", 1, 3).await.unwrap(), 3);
    assert_eq!(
        b.get_path::<Vec<String>>("type.values")
            .await
            .unwrap()
            .unwrap(),
        ["t2", "t4", "t5"]
    );
    assert_eq!(
        b.array_trim_all("$.type.values", 0, 1).await.unwrap(),
        [Some(2)]
    );
}

#[tokio::test]
async fn redisson_array_poll() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&with_values(&["t1", "t2", "t4", "t5", "t6"]))
        .await
        .unwrap();
    assert_eq!(
        b.array_pop::<String>("type.values")
            .await
            .unwrap()
            .as_deref(),
        Some("t6")
    );
    assert_eq!(b.array_len("type.values").await.unwrap(), Some(4));
    assert_eq!(
        b.array_pop_all::<String>("$.type.values").await.unwrap(),
        [Some("t5".to_string())]
    );
    assert_eq!(b.array_len("type.values").await.unwrap(), Some(3));
    assert_eq!(
        b.array_pop_front::<String>("type.values")
            .await
            .unwrap()
            .as_deref(),
        Some("t1")
    );
    assert_eq!(b.array_len("type.values").await.unwrap(), Some(2));
    assert_eq!(
        b.array_pop_front_all::<String>("$.type.values")
            .await
            .unwrap(),
        [Some("t2".to_string())]
    );
    assert_eq!(b.array_len("type.values").await.unwrap(), Some(1));
    assert_eq!(
        b.array_pop_at::<String>("type.values", 0)
            .await
            .unwrap()
            .as_deref(),
        Some("t4")
    );
}

#[tokio::test]
async fn redisson_array_size() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&with_values(&["t1", "t2", "t4"])).await.unwrap();
    assert_eq!(b.array_len("type.values").await.unwrap(), Some(3));
    assert_eq!(b.array_len_all("$.type.values").await.unwrap(), [Some(3)]);
}

#[tokio::test]
async fn redisson_array_insert() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&with_values(&["t1", "t2", "t4"])).await.unwrap();
    assert_eq!(b.array_insert("type.values", 2, ["t3"]).await.unwrap(), 4);
    assert_eq!(
        b.array_insert_all("$.type.values", 3, ["t5"])
            .await
            .unwrap(),
        [Some(5)]
    );
    assert_eq!(
        b.get_path::<Vec<String>>("type.values")
            .await
            .unwrap()
            .unwrap(),
        ["t1", "t2", "t3", "t5", "t4"]
    );
}

#[tokio::test]
async fn redisson_array_index() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&with_values(&[
        "t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8",
    ]))
    .await
    .unwrap();
    assert_eq!(b.array_index("type.values", "t3", None).await.unwrap(), 2);
    assert_eq!(
        b.array_index_all("$.type.values", "t2", None)
            .await
            .unwrap(),
        [Some(1)]
    );
    assert_eq!(
        b.array_index("type.values", "t3", Some((3, 6)))
            .await
            .unwrap(),
        -1
    );
    assert_eq!(
        b.array_index_all("$.type.values", "t3", Some((2, 7)))
            .await
            .unwrap(),
        [Some(2)]
    );
}

#[tokio::test]
async fn redisson_array_append() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&with_values(&["t1", "t2"])).await.unwrap();
    assert_eq!(
        b.array_append("$.type.values", ["t3", "t4"]).await.unwrap(),
        4
    );
    assert_eq!(
        b.get_path::<Vec<String>>("type.values")
            .await
            .unwrap()
            .unwrap(),
        ["t1", "t2", "t3", "t4"]
    );
    assert_eq!(
        b.array_append_all("$.type.values", ["t5", "t6"])
            .await
            .unwrap(),
        [Some(6)]
    );
}

#[tokio::test]
async fn redisson_string_append() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&named("name1")).await.unwrap();
    assert_eq!(b.string_append("name", "23").await.unwrap(), 7);
    assert_eq!(
        b.get_path::<String>("name").await.unwrap().as_deref(),
        Some("name123")
    );
    assert_eq!(
        b.string_append_all("$.name", "45").await.unwrap(),
        [Some(9)]
    );
    assert_eq!(
        b.get_path::<String>("name").await.unwrap().as_deref(),
        Some("name12345")
    );
}

#[tokio::test]
async fn redisson_string_size() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    assert_eq!(b.string_len("name").await.unwrap(), None);
    b.set(&TestType {
        name: Some("name1".into()),
        kind: Some(values(&["t1", "t2"])),
    })
    .await
    .unwrap();
    assert_eq!(b.string_len("name").await.unwrap(), Some(5));
    assert_eq!(b.string_len_all("$.name").await.unwrap(), [Some(5)]);
}

#[tokio::test]
async fn redisson_get_and_set() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&named("name1")).await.unwrap();
    let nt = NestedType {
        value: Some(123),
        values: Some(vec!["t1".into(), "t2".into()]),
        ..NestedType::default()
    };
    b.set_path("$.type", &nt).await.unwrap();
    let nt2 = NestedType {
        value: Some(124),
        values: Some(vec!["t4".into(), "t3".into()]),
        ..NestedType::default()
    };
    assert_eq!(b.get_and_set_path("type", &nt2).await.unwrap(), Some(nt));
    assert_eq!(b.get_path::<NestedType>("type").await.unwrap(), Some(nt2));
}

#[tokio::test]
async fn redisson_keys() {
    let b: JsonBucket<Value> = bucket(&unique("json")).await;
    b.set(&json!({"a": false, "nested": {"a": {"b": 2, "c": 1, "d": 3}}}))
        .await
        .unwrap();
    assert_eq!(b.object_keys().await.unwrap(), ["a", "nested"]);
    assert_eq!(
        b.object_keys_path("nested.a").await.unwrap(),
        ["b", "c", "d"]
    );
    assert_eq!(
        b.object_keys_all("$.nested.a").await.unwrap(),
        [vec!["b".to_string(), "c".into(), "d".into()]]
    );
}

#[tokio::test]
async fn redisson_compare_and_set() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&named("name1")).await.unwrap();
    let nt = NestedType {
        value: Some(123),
        values: Some(vec!["t1".into(), "t2".into()]),
        ..NestedType::default()
    };
    b.set_path("$.type", &nt).await.unwrap();
    let nt = b.get_path::<NestedType>("type").await.unwrap().unwrap();
    let nt2 = NestedType {
        value: Some(124),
        values: Some(vec!["t4".into(), "t3".into()]),
        ..NestedType::default()
    };
    assert!(!b
        .compare_and_set_path("$.type", None, Some(&nt2))
        .await
        .unwrap());
    assert!(b
        .compare_and_set_path("$.type", Some(&nt), Some(&nt2))
        .await
        .unwrap());
    assert_eq!(b.get_path::<i64>("type.value").await.unwrap(), Some(124));
    let (v1, v2) = (vec!["t4", "t3"], vec!["t5", "t6"]);
    assert!(b
        .compare_and_set_path("type.values", Some(&v1), Some(&v2))
        .await
        .unwrap());
    assert_eq!(
        b.get_path::<Vec<Vec<String>>>("$.type.values")
            .await
            .unwrap()
            .unwrap()[0],
        ["t5", "t6"]
    );
}

#[tokio::test]
async fn redisson_set_if_exists() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&named("name1")).await.unwrap();
    let nt2 = NestedType {
        value: Some(124),
        ..NestedType::default()
    };
    assert!(!b.set_path("$.type", &nt2).if_exists().await.unwrap());
    let nt = NestedType {
        value: Some(123),
        ..NestedType::default()
    };
    b.set_path("$.type", &nt).await.unwrap();
    assert_eq!(b.get_path::<i64>("type.value").await.unwrap(), Some(123));
    assert!(b.set_path("$.type", &nt2).if_exists().await.unwrap());
    assert_eq!(b.get_path::<i64>("type.value").await.unwrap(), Some(124));
}

#[tokio::test]
async fn redisson_try_set() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&named("name1")).await.unwrap();
    let nt = NestedType {
        value: Some(123),
        ..NestedType::default()
    };
    b.set_path("$.type", &nt).await.unwrap();
    let nt2 = NestedType {
        value: Some(124),
        ..NestedType::default()
    };
    assert!(!b.set_path("$.type", &nt2).if_absent().await.unwrap());
    assert!(!b.set_path("type", &nt2).if_absent().await.unwrap());
    assert_eq!(b.get_path::<i64>("type.value").await.unwrap(), Some(123));
}

#[tokio::test]
async fn redisson_delete() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    assert!(!b.del().await.unwrap());
    b.set(&named("name1")).await.unwrap();
    assert!(b.del().await.unwrap());
}

#[tokio::test]
async fn redisson_merge() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    b.set(&named("name1")).await.unwrap();
    b.merge("$.name", "name2").await.unwrap();
    assert_eq!(
        b.get().await.unwrap().unwrap().name.as_deref(),
        Some("name2")
    );
}

#[tokio::test]
async fn redisson_set_get() {
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    assert_eq!(b.get().await.unwrap(), None);
    b.set(&named("name1")).await.unwrap();
    assert_eq!(
        b.get().await.unwrap().unwrap().name.as_deref(),
        Some("name1")
    );
    b.set_path("$.name", "name2").await.unwrap();
    assert_eq!(
        b.get().await.unwrap().unwrap().name.as_deref(),
        Some("name2")
    );
    assert_eq!(
        b.get_path::<String>("name").await.unwrap().as_deref(),
        Some("name2")
    );
    b.set_path(
        "$.type",
        &NestedType {
            value: Some(123),
            values: Some(vec!["t1".into(), "t2".into()]),
            ..NestedType::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        b.get_path::<Vec<i64>>("$.type.value")
            .await
            .unwrap()
            .unwrap(),
        [123]
    );
    assert_eq!(b.get_path::<i64>("type.value").await.unwrap(), Some(123));
    assert_eq!(
        b.get_path::<Vec<String>>("type.values")
            .await
            .unwrap()
            .unwrap(),
        ["t1", "t2"]
    );
}

#[tokio::test]
async fn redisson_set_with_fpha() {
    let b: JsonBucket<Vec<f64>> = bucket(&unique("json")).await;
    b.set_path("$", &[1.5, 2.5, 3.5])
        .fpha(Fpha::Fp32)
        .await
        .unwrap();
    assert_eq!(b.get().await.unwrap().unwrap(), [1.5, 2.5, 3.5]);
}

#[tokio::test]
async fn redisson_set_if_absent_and_if_exists_with_fpha() {
    let b: JsonBucket<Vec<f64>> = bucket(&unique("json")).await;
    assert!(!b
        .set_path("$", &[1.5, 2.5])
        .if_exists()
        .fpha(Fpha::Fp32)
        .await
        .unwrap());
    assert!(b
        .set_path("$", &[1.5, 2.5, 3.5])
        .if_absent()
        .fpha(Fpha::Fp32)
        .await
        .unwrap());
    assert!(!b
        .set_path("$", &[4.5, 5.5])
        .if_absent()
        .fpha(Fpha::Fp32)
        .await
        .unwrap());
    assert_eq!(b.get().await.unwrap().unwrap(), [1.5, 2.5, 3.5]);
    assert!(b
        .set_path("$", &[4.5, 5.5])
        .if_exists()
        .fpha(Fpha::Fp32)
        .await
        .unwrap());
    assert_eq!(b.get().await.unwrap().unwrap(), [4.5, 5.5]);
}

// Own: the RBucket-style root methods, which Redisson's tests do not cover.
#[tokio::test]
async fn root_writes_ttls_and_reads() {
    use std::time::Duration;
    let b: JsonBucket<TestType> = bucket(&unique("json")).await;
    assert!(b.try_set(&named("a")).await.unwrap());
    assert!(!b.try_set(&named("b")).await.unwrap());
    assert!(b.update(&named("c")).await.unwrap());
    assert!(!bucket::<TestType>(&unique("json"))
        .await
        .update(&named("x"))
        .await
        .unwrap());
    assert_eq!(
        b.get_and_set(&named("d"), Some(Duration::from_secs(60)))
            .await
            .unwrap(),
        Some(named("c"))
    );
    assert!(b.ttl().await.unwrap().is_some());
    b.set(&named("e")).keep_ttl().await.unwrap();
    assert!(b.ttl().await.unwrap().is_some());
    assert_eq!(b.get_and_persist().await.unwrap(), Some(named("e")));
    assert_eq!(b.ttl().await.unwrap(), None);
    assert_eq!(
        b.get_and_expire(Duration::from_secs(30)).await.unwrap(),
        Some(named("e"))
    );
    assert!(b
        .compare_and_set(Some(&named("e")), Some(&named("f")))
        .await
        .unwrap());
    assert!(!b
        .compare_and_set(Some(&named("e")), Some(&named("g")))
        .await
        .unwrap());
    assert_eq!(b.take().await.unwrap(), Some(named("f")));
    assert!(!b.exists().await.unwrap());
    assert!(b.compare_and_set(None, Some(&named("h"))).await.unwrap());
    assert!(b
        .try_set(&named("i"))
        .ttl(Duration::from_secs(5))
        .await
        .is_ok());
    assert!(b.toggle_all("$.missing").await.unwrap().is_empty());
}

#[tokio::test]
async fn toggle_and_remove_path() {
    let b: JsonBucket<Value> = bucket(&unique("json")).await;
    b.set(&json!({"on": false, "list": [1, 2]})).await.unwrap();
    assert!(b.toggle("on").await.unwrap());
    assert_eq!(b.toggle_all("$.on").await.unwrap(), [Some(false)]);
    assert_eq!(b.remove_path("$.list").await.unwrap(), 1);
    assert_eq!(b.get().await.unwrap(), Some(json!({"on": false})));
}

#[tokio::test]
async fn redisson_buckets_set_and_get_with_paths() {
    let client = redis810_client().await;
    let buckets = client.json_buckets::<TestType>();
    let tag = unique("jb");
    let keys: Vec<String> = (0..100).map(|i| format!("{tag}-{i}")).collect();
    let entries: Vec<(&str, TestType)> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| {
            (
                k.as_str(),
                TestType {
                    name: Some(format!("name{i}")),
                    kind: Some(NestedType {
                        value: Some(i as i64),
                        ..NestedType::default()
                    }),
                },
            )
        })
        .collect();
    buckets.set(&entries).await.unwrap();
    let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    let all = buckets.get(&refs).await.unwrap();
    assert_eq!(all.len(), 100);
    assert!(all.iter().all(Option::is_some));
    let values: Vec<Option<Vec<i64>>> = buckets.get_path("$.type.value", &refs).await.unwrap();
    assert_eq!(values[7], Some(vec![7]));
    let bumped: Vec<(&str, i64)> = refs
        .iter()
        .enumerate()
        .map(|(i, k)| (*k, i as i64 + 1))
        .collect();
    buckets.set_path("$.type.value", &bumped).await.unwrap();
    let after: Vec<Option<Vec<i64>>> = buckets.get_path("$.type.value", &refs).await.unwrap();
    assert_eq!(after[7], Some(vec![8]));
    let missing = buckets.get(&[unique("none").as_str()]).await.unwrap();
    assert_eq!(missing, [None]);
}

#[tokio::test]
async fn redis_7_has_no_json() {
    let b: JsonBucket<TestType> = common::client().await.json_bucket(unique("json"));
    assert!(matches!(b.get().await, Err(Error::Unsupported(_))));
}

#[tokio::test]
async fn every_operation_runs_on_a_cluster() {
    let topology = common::topology::Topology::cluster_on("redis:8.10-alpine").await;
    let client = redissun::Client::builder()
        .url(topology.cluster_url())
        .build()
        .await
        .expect("could not connect to the cluster");
    let b: JsonBucket<Value> = client.json_bucket(unique("json"));
    b.set(&json!({"n": 1, "list": []})).await.unwrap();
    assert_eq!(b.incr_by("n", 2i64).await.unwrap(), 3);
    b.array_append("list", ["x"]).await.unwrap();
    assert_eq!(
        b.take().await.unwrap(),
        Some(json!({"n": 3, "list": ["x"]}))
    );
    let buckets = client.json_buckets::<Value>();
    let (k1, k2) = (unique("a"), unique("b"));
    buckets
        .set(&[(k1.as_str(), json!(1)), (k2.as_str(), json!(2))])
        .await
        .unwrap();
    assert_eq!(
        buckets.get(&[k1.as_str(), k2.as_str()]).await.unwrap(),
        [Some(json!(1)), Some(json!(2))]
    );
}
