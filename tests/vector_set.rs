//! Tests of `VectorSet`, Redisson's `RVectorSet`, on `redis:8.10-alpine`. Ported from Redisson 4.8.0
//! `RedissonVectorSetTest` (`redisson_<snake_case>`), each with its own set filled as Redisson's `setUp` fills it.

mod common;

use common::{redis810_client, unique};
use futures::TryStreamExt;
use redissun::vector_set::{Quantization, Similar};
use redissun::{Error, Object, VectorSet};
use serde::{Deserialize, Serialize};
use std::ops::Bound;

#[derive(Serialize, Deserialize, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
struct TestAttributes {
    string_value: String,
    int_value: i64,
}

fn attrs(s: &str, i: i64) -> TestAttributes {
    TestAttributes {
        string_value: s.into(),
        int_value: i,
    }
}

async fn empty() -> VectorSet {
    redis810_client().await.vector_set(unique("vset"))
}

/// Redisson's `setUp`: A (1, 1), B (-1, -1), C (-1, 1), D (1, -1).
async fn abcd() -> VectorSet {
    let v = empty().await;
    for (e, x, y) in [
        ("A", 1.0, 1.0),
        ("B", -1.0, -1.0),
        ("C", -1.0, 1.0),
        ("D", 1.0, -1.0),
    ] {
        assert!(v.add(e, &[x, y]).await.unwrap());
    }
    v
}

fn rounded(values: Vec<f64>) -> Vec<i64> {
    values.into_iter().map(|v| v.round() as i64).collect()
}

#[tokio::test]
async fn redisson_add() {
    let v = abcd().await;
    assert!(v.add("E", &[1.0, 0.0]).await.unwrap());
    assert_eq!(rounded(v.vector("E").await.unwrap().unwrap()), [1, 0]);
    assert!(!v.add("E", &[4.0, 10.0]).await.unwrap());
    let mut e = rounded(v.vector("E").await.unwrap().unwrap());
    e.sort();
    assert_eq!(e, [4, 10]);
    assert_eq!(v.len().await.unwrap(), 5);
}

#[tokio::test]
async fn redisson_size() {
    let v = abcd().await;
    assert_eq!(v.len().await.unwrap(), 4);
    v.add("E", &[1.0, 0.0]).await.unwrap();
    assert_eq!(v.len().await.unwrap(), 5);
    v.remove("E").await.unwrap();
    assert_eq!(v.len().await.unwrap(), 4);
}

#[tokio::test]
async fn redisson_dimensions() {
    let v = abcd().await;
    assert_eq!(v.dimensions().await.unwrap(), 2);
    let high = empty().await;
    high.add("high-dim", &[1.0, 2.0, 3.0, 4.0, 5.0])
        .await
        .unwrap();
    assert_eq!(high.dimensions().await.unwrap(), 5);
}

#[tokio::test]
async fn redisson_get_vector() {
    let v = abcd().await;
    let a = v.vector("A").await.unwrap().unwrap();
    assert_eq!(a.len(), 2);
    assert!(
        (a[0] - 1.0).abs() < 0.1 && (a[1] - 1.0).abs() < 0.1,
        "{a:?}"
    );
    assert_eq!(v.vector("NON_EXISTENT").await.unwrap(), None);
}

#[tokio::test]
async fn redisson_get_raw_vector() {
    let v = empty().await;
    v.add("high-dim", &[1.0, 2.0, 3.0, 4.0, 5.0]).await.unwrap();
    let raw = v.raw_vector("high-dim").await.unwrap().unwrap();
    assert_eq!(raw.quantization, "int8");
    assert_eq!(raw.data.len(), 5);
    assert!(raw.norm > 0.0);
    assert!(raw.range.is_some());
    assert_eq!(v.raw_vector("NON_EXISTENT").await.unwrap(), None);
}

#[tokio::test]
async fn redisson_get_and_set_attributes() {
    let v = abcd().await;
    assert!(v
        .set_attributes("A", &attrs("test value", 42))
        .await
        .unwrap());
    assert_eq!(
        v.attributes::<TestAttributes>("A").await.unwrap(),
        Some(attrs("test value", 42))
    );
    assert!(v.set_attributes("A", &attrs("test 2", 52)).await.unwrap());
    assert_eq!(
        v.attributes::<TestAttributes>("A").await.unwrap(),
        Some(attrs("test 2", 52))
    );
    assert!(!v
        .set_attributes("NON_EXISTENT", &attrs("x", 1))
        .await
        .unwrap());
    assert_eq!(
        v.attributes::<TestAttributes>("NON_EXISTENT")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn redisson_get_info() {
    let v = abcd().await;
    let info = v.info().await.unwrap();
    assert_eq!(info.dimensions, 2);
    assert_eq!(info.size, 4);
    assert_eq!(info.quantization, Some(Quantization::Q8));
    for quantization in [Quantization::Bin, Quantization::NoQuant] {
        let other = empty().await;
        other
            .add("G", &[0.7, 0.7, 0.4])
            .quantization(quantization)
            .effort(5)
            .await
            .unwrap();
        let info = other.info().await.unwrap();
        assert_eq!(info.dimensions, 3);
        assert_eq!(info.quantization, Some(quantization));
        assert_eq!(info.size, 1);
    }
}

#[tokio::test]
async fn redisson_get_neighbors_and_entries() {
    let v = abcd().await;
    v.add("E", &[1.1, 1.1]).await.unwrap();
    let neighbors: Vec<String> = v.neighbors("A").await.unwrap().concat();
    assert!(neighbors.contains(&"E".to_string()), "{neighbors:?}");
    assert!(v.neighbors("NON_EXISTENT").await.unwrap().is_empty());
    let entries = v.neighbors_with_scores("A").await.unwrap().concat();
    let e = entries
        .iter()
        .find(|(n, _)| n == "E")
        .expect("E is a neighbour");
    assert!((0.0..=1.0).contains(&e.1), "{entries:?}");
    assert!(v
        .neighbors_with_scores("NON_EXISTENT")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn redisson_random() {
    let v = abcd().await;
    let one = v.random().await.unwrap().unwrap();
    assert!(["A", "B", "C", "D"].contains(&one.as_str()));
    for e in v.random_many(100).await.unwrap() {
        v.remove(&e).await.unwrap();
    }
    assert_eq!(v.random().await.unwrap(), None);
}

#[tokio::test]
async fn redisson_random_multiple() {
    let v = abcd().await;
    let three = v.random_many(3).await.unwrap();
    assert!(three.len() <= 3);
    assert!(three
        .iter()
        .all(|e| ["A", "B", "C", "D"].contains(&e.as_str())));
    assert_eq!(v.random_many(10).await.unwrap().len(), 4);
    assert!(v.random_many(0).await.unwrap().is_empty());
}

#[tokio::test]
async fn redisson_remove() {
    let v = abcd().await;
    assert!(v.remove("A").await.unwrap());
    assert_eq!(v.len().await.unwrap(), 3);
    assert_eq!(v.vector("A").await.unwrap(), None);
    assert!(!v.remove("NON_EXISTENT_ELEMENT").await.unwrap());
    assert!(!v.contains("A").await.unwrap());
    assert!(v.contains("B").await.unwrap());
}

#[tokio::test]
async fn redisson_get_similar() {
    let v = abcd().await;
    assert!(
        v.similar(&Similar::element("A").count(2))
            .await
            .unwrap()
            .len()
            <= 2
    );
    let near = v
        .similar(&Similar::vector(&[1.0, 1.0]).count(2))
        .await
        .unwrap();
    assert!(
        near.len() <= 2 && near.contains(&"A".to_string()),
        "{near:?}"
    );
    assert!(matches!(
        v.similar(&Similar::element("NON_EXISTENT").count(2)).await,
        Err(Error::Redis(_))
    ));
}

#[tokio::test]
async fn redisson_get_similar_entries() {
    let v = abcd().await;
    let near = v
        .similar_with_scores(&Similar::vector(&[1.0, 1.0]).count(2))
        .await
        .unwrap();
    assert!(near.len() <= 2);
    let a = near.iter().find(|(e, _)| e == "A").expect("A");
    assert!((a.1 - 1.0).abs() < 0.1);
    assert!(matches!(
        v.similar_with_scores(&Similar::element("NON_EXISTENT").count(2))
            .await,
        Err(Error::Redis(_))
    ));
}

#[tokio::test]
async fn redisson_get_similar_entries_with_attributes() {
    let v = abcd().await;
    assert!(v
        .add("F", &[0.5, 0.5])
        .attributes(&attrs("test attribute", 100))
        .await
        .unwrap());
    let near = v
        .similar_with_attributes(&Similar::element("F").count(4).epsilon(0.2))
        .await
        .unwrap();
    assert_eq!(near.len(), 2, "{near:?}");
    for entry in near {
        assert!(entry.score > 0.8);
        assert_eq!(entry.attributes.is_some(), entry.element == "F");
    }
}

#[tokio::test]
async fn redisson_add_with_attributes_and_quantization() {
    let v = abcd().await;
    v.add("F", &[0.5, 0.5])
        .attributes(&attrs("test attribute", 100))
        .await
        .unwrap();
    assert_eq!(
        v.attributes::<TestAttributes>("F").await.unwrap(),
        Some(attrs("test attribute", 100))
    );
    assert!(v
        .add("G", &[0.7, 0.7])
        .quantization(Quantization::Q8)
        .effort(5)
        .await
        .unwrap());
    assert_eq!(v.vector("G").await.unwrap().unwrap().len(), 2);
    assert_eq!(v.vector("АА").await.unwrap(), None);
}

#[tokio::test]
async fn redisson_get_similar_with_filtering() {
    let v = abcd().await;
    v.add("F1", &[0.5, 0.5])
        .attributes(&attrs("category1", 2000))
        .await
        .unwrap();
    v.add("F2", &[0.6, 0.6])
        .attributes(&attrs("category2", 1980))
        .await
        .unwrap();
    let filtered = v
        .similar(
            &Similar::vector(&[0.5, 0.5])
                .count(5)
                .filter(".intValue > 1990")
                .filter_effort(100),
        )
        .await
        .unwrap();
    assert!(filtered.contains(&"F1".to_string()));
    assert!(!filtered.contains(&"F2".to_string()));
}

#[tokio::test]
async fn redisson_add_invalid_dimension() {
    let v = abcd().await;
    assert!(matches!(
        v.add("invalid-dim", &[1.0, 2.0, 3.0]).await,
        Err(Error::Redis(_))
    ));
}

#[tokio::test]
async fn redisson_get_similar_with_linear_scan_effort_and_main_thread() {
    let v = abcd().await;
    assert!(!v
        .similar(&Similar::element("A").count(2).linear_scan())
        .await
        .unwrap()
        .is_empty());
    let effort = v
        .similar_with_scores(&Similar::vector(&[1.0, 1.0]).count(2).effort(10))
        .await
        .unwrap();
    assert!(!effort.is_empty() && effort.len() <= 2);
    assert!(!v
        .similar(&Similar::element("A").count(2).main_thread())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn redisson_add_with_reduce_option() {
    let v = empty().await;
    assert!(v
        .add("FirstElement", &[1.0, 1.0, 1.0, 1.0])
        .reduce(2)
        .await
        .unwrap());
    assert!(v.add("H", &[0.8, 0.8, 0.8, 0.8]).reduce(2).await.unwrap());
    assert_eq!(v.vector("H").await.unwrap().unwrap().len(), 2);
}

// Own: FP32 blobs, lexicographic ranges and the paged iterator, which Redisson's tests do not cover.
#[tokio::test]
async fn fp32_vectors_ranges_and_iteration() {
    let v = empty().await;
    for i in 0..25 {
        v.add(&format!("e{i:02}"), &[i as f32, 1.0f32])
            .cas()
            .await
            .unwrap();
    }
    assert_eq!(v.len().await.unwrap(), 25);
    assert_eq!(
        v.range(Bound::Included("e03"), Bound::Excluded("e06"), None)
            .await
            .unwrap(),
        ["e03", "e04", "e05"]
    );
    assert_eq!(
        v.range(Bound::Unbounded, Bound::Unbounded, Some(2))
            .await
            .unwrap(),
        ["e00", "e01"]
    );
    let all: Vec<String> = v.iter().try_collect().await.unwrap();
    assert_eq!(all, (0..25).map(|i| format!("e{i:02}")).collect::<Vec<_>>());
    let near = v
        .similar(&Similar::vector(&[3.0f32, 1.0f32]).count(1))
        .await
        .unwrap();
    assert_eq!(near.len(), 1);
    assert!(v.del().await.unwrap());
    assert!(v.is_empty().await.unwrap());
}

#[tokio::test]
async fn redis_7_has_no_vector_set() {
    let v = common::client().await.vector_set(unique("vset"));
    assert!(matches!(v.len().await, Err(Error::Unsupported(_))));
}

#[tokio::test]
async fn every_operation_runs_on_a_cluster() {
    let topology = common::topology::Topology::cluster_on("redis:8.10-alpine").await;
    let client = redissun::Client::builder()
        .url(topology.cluster_url())
        .build()
        .await
        .expect("could not connect to the cluster");
    let v = client.vector_set(unique("vset"));
    v.add("a", &[1.0, 0.0]).await.unwrap();
    v.add("b", &[0.0, 1.0]).await.unwrap();
    assert_eq!(
        v.similar(&Similar::element("a").count(1)).await.unwrap(),
        ["a"]
    );
    assert!(v.remove("b").await.unwrap());
    assert!(v.del().await.unwrap());
}
