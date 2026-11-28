//! Tests of `CountMin`, Redisson's `RCountMin`, on `redis:8.10-alpine`. Ported from Redisson 4.8.0
//! `RedissonCountMinTest` (`redisson_<snake_case>`). The batch, reactive and Rx tests are not ported: redissun has one
//! async API and `Batch` has no count-min view; null and negative increments cannot be written in Rust (`u64`).

mod common;

use common::{redis810_client, unique};
use redissun::{CountMin, Error, JsonCodec, Object, StringCodec};
use std::time::Duration;

type Cms = CountMin<String, JsonCodec>;

async fn cms(name: &str) -> Cms {
    redis810_client().await.count_min(name.to_string())
}

async fn sized(name: &str) -> Cms {
    let c = cms(name).await;
    c.init_by_dim(2000, 5).await.unwrap();
    c
}

#[tokio::test]
async fn redisson_init_by_dimensions() {
    let info = sized(&unique("cms")).await.info().await.unwrap();
    assert_eq!((info.width, info.depth, info.count), (2000, 5, 0));
}

#[tokio::test]
async fn redisson_init_by_probability() {
    let c = cms(&unique("cms")).await;
    c.init_by_prob(0.001, 0.01).await.unwrap();
    let info = c.info().await.unwrap();
    assert!(info.width > 0 && info.depth > 0);
    assert_eq!(info.count, 0);
}

#[tokio::test]
async fn redisson_init_duplicate() {
    let c = cms(&unique("cms")).await;
    c.init_by_dim(100, 5).await.unwrap();
    assert!(matches!(c.init_by_dim(100, 5).await, Err(Error::Redis(_))));
}

#[tokio::test]
async fn redisson_add_and_count_without_init() {
    let c = cms(&unique("cms")).await;
    assert!(matches!(c.add("element").await, Err(Error::Redis(_))));
    assert!(matches!(c.count("element").await, Err(Error::Redis(_))));
}

#[tokio::test]
async fn redisson_add() {
    let c = sized(&unique("cms")).await;
    assert_eq!(c.add("foo").await.unwrap(), 1);
    assert_eq!(c.add("foo").await.unwrap(), 2);
    assert_eq!(c.add("bar").await.unwrap(), 1);
    assert_eq!(c.count("foo").await.unwrap(), 2);
    assert_eq!(c.count("bar").await.unwrap(), 1);
}

#[tokio::test]
async fn redisson_add_with_increment() {
    let c = sized(&unique("cms")).await;
    assert_eq!(c.add_by("foo", 10).await.unwrap(), 10);
    assert_eq!(c.add_by("foo", 5).await.unwrap(), 15);
    assert_eq!(c.count("foo").await.unwrap(), 15);
}

#[tokio::test]
async fn redisson_add_bulk() {
    let c = sized(&unique("cms")).await;
    assert_eq!(
        c.add_many([("foo", 10), ("bar", 42)]).await.unwrap(),
        [10, 42]
    );
    assert_eq!(c.add_many([("only", 7)]).await.unwrap(), [7]);
}

#[tokio::test]
async fn redisson_add_bulk_accumulates() {
    let c = sized(&unique("cms")).await;
    c.add_many([("foo", 3)]).await.unwrap();
    assert_eq!(c.add_many([("foo", 4)]).await.unwrap(), [7]);
    assert_eq!(c.count("foo").await.unwrap(), 7);
}

#[tokio::test]
async fn redisson_count_unknown_element() {
    let c = sized(&unique("cms")).await;
    c.add("foo").await.unwrap();
    assert_eq!(c.count("never-added").await.unwrap(), 0);
}

#[tokio::test]
async fn redisson_count_bulk() {
    let c = sized(&unique("cms")).await;
    c.add_by("foo", 10).await.unwrap();
    c.add_by("bar", 42).await.unwrap();
    assert_eq!(
        c.count_many(["foo", "bar", "absent"]).await.unwrap(),
        [10, 42, 0]
    );
    assert_eq!(c.count_many(["foo"]).await.unwrap(), [10]);
    assert!(c.count_many(Vec::<&str>::new()).await.unwrap().is_empty());
}

#[tokio::test]
async fn redisson_count_never_underestimates() {
    let c = sized(&unique("cms")).await;
    let items: Vec<String> = (0..500).map(|i| format!("element-{i}")).collect();
    c.add_many(items.iter().enumerate().map(|(i, item)| (item, i as u64)))
        .await
        .unwrap();
    let counts = c.count_many(&items).await.unwrap();
    for (i, count) in counts.into_iter().enumerate() {
        assert!(count >= i as u64, "element-{i}: {count}");
    }
}

#[tokio::test]
async fn redisson_info_count() {
    let c = sized(&unique("cms")).await;
    c.add_by("foo", 10).await.unwrap();
    c.add_by("bar", 32).await.unwrap();
    assert_eq!(c.info().await.unwrap().count, 42);
}

/// Sketches in one hash slot, so a merge also runs on a cluster.
fn names(n: usize) -> Vec<String> {
    let tag = unique("cms");
    (0..n).map(|i| format!("{{{tag}}}:{i}")).collect()
}

#[tokio::test]
async fn redisson_merge() {
    let n = names(3);
    let (s1, s2, dest) = (sized(&n[0]).await, sized(&n[1]).await, sized(&n[2]).await);
    s1.add_by("foo", 10).await.unwrap();
    s2.add_by("foo", 5).await.unwrap();
    s2.add_by("bar", 3).await.unwrap();
    dest.merge_from(&[n[0].as_str(), n[1].as_str()], None)
        .await
        .unwrap();
    assert_eq!(dest.count("foo").await.unwrap(), 15);
    assert_eq!(dest.count("bar").await.unwrap(), 3);
}

#[tokio::test]
async fn redisson_merge_with_weights() {
    let n = names(3);
    let (s1, s2, dest) = (sized(&n[0]).await, sized(&n[1]).await, sized(&n[2]).await);
    s1.add_by("foo", 10).await.unwrap();
    s2.add_by("foo", 5).await.unwrap();
    dest.merge_from(&[n[0].as_str(), n[1].as_str()], Some(&[2, 3]))
        .await
        .unwrap();
    assert_eq!(dest.count("foo").await.unwrap(), 10 * 2 + 5 * 3);
}

#[tokio::test]
async fn redisson_merge_single_source() {
    let n = names(2);
    let (source, dest) = (sized(&n[0]).await, sized(&n[1]).await);
    source.add_by("foo", 7).await.unwrap();
    dest.merge_from(&[n[0].as_str()], None).await.unwrap();
    assert_eq!(dest.count("foo").await.unwrap(), 7);
}

#[tokio::test]
async fn redisson_merge_discards_existing_counts() {
    let n = names(2);
    let (source, dest) = (sized(&n[0]).await, sized(&n[1]).await);
    dest.add_by("foo", 4).await.unwrap();
    source.add_by("foo", 6).await.unwrap();
    dest.merge_from(&[n[0].as_str()], None).await.unwrap();
    assert_eq!(dest.count("foo").await.unwrap(), 6);
    assert_eq!(dest.info().await.unwrap().count, 6);
}

#[tokio::test]
async fn redisson_merge_accumulates_when_destination_is_also_source() {
    let n = names(2);
    let (source, dest) = (sized(&n[0]).await, sized(&n[1]).await);
    dest.add_by("foo", 4).await.unwrap();
    source.add_by("foo", 6).await.unwrap();
    dest.merge_from(&[n[1].as_str(), n[0].as_str()], None)
        .await
        .unwrap();
    assert_eq!(dest.count("foo").await.unwrap(), 10);
}

#[tokio::test]
async fn redisson_merge_is_idempotent_on_repeat() {
    let n = names(2);
    let (source, dest) = (sized(&n[0]).await, sized(&n[1]).await);
    source.add_by("foo", 6).await.unwrap();
    dest.merge_from(&[n[0].as_str()], None).await.unwrap();
    dest.merge_from(&[n[0].as_str()], None).await.unwrap();
    assert_eq!(dest.count("foo").await.unwrap(), 6);
}

#[tokio::test]
async fn redisson_merge_dimension_mismatch_and_not_initialized() {
    let n = names(3);
    let source = cms(&n[0]).await;
    source.init_by_dim(1000, 5).await.unwrap();
    let dest = sized(&n[1]).await;
    assert!(matches!(
        dest.merge_from(&[n[0].as_str()], None).await,
        Err(Error::Redis(_))
    ));
    let missing = cms(&n[2]).await;
    assert!(matches!(
        missing.merge_from(&[n[1].as_str()], None).await,
        Err(Error::Redis(_))
    ));
}

#[tokio::test]
async fn redisson_merge_args_rejects_empty_sources_and_weights_mismatch() {
    let c = sized(&unique("cms")).await;
    assert!(matches!(
        c.merge_from(&[], None).await,
        Err(Error::Config(_))
    ));
    assert!(matches!(
        c.merge_from(&["a", "b"], Some(&[1])).await,
        Err(Error::Config(_))
    ));
}

#[tokio::test]
async fn redisson_custom_codec() {
    let c: CountMin<String, StringCodec> = redis810_client()
        .await
        .with_codec(StringCodec)
        .count_min(unique("cms"));
    c.init_by_dim(2000, 5).await.unwrap();
    c.add_by("foo", 9).await.unwrap();
    assert_eq!(c.count("foo").await.unwrap(), 9);
}

#[tokio::test]
async fn redisson_non_string_elements() {
    let c: CountMin<i32, JsonCodec> = redis810_client().await.count_min(unique("cms"));
    c.init_by_dim(2000, 5).await.unwrap();
    c.add_by(&1, 5).await.unwrap();
    c.add_by(&2, 7).await.unwrap();
    assert_eq!(c.count(&1).await.unwrap(), 5);
    assert_eq!(c.count_many([&1, &2]).await.unwrap(), [5, 7]);
}

#[tokio::test]
async fn redisson_expire_delete_and_rename() {
    let c = sized(&unique("cms")).await;
    c.add_by("foo", 6).await.unwrap();
    assert!(c.expire(Duration::from_secs(10)).await.unwrap());
    assert!(c.ttl().await.unwrap().is_some());
    let to = unique("cms");
    c.rename(&to).await.unwrap();
    let renamed = cms(&to).await;
    assert_eq!(renamed.count("foo").await.unwrap(), 6);
    assert!(renamed.del().await.unwrap());
    assert!(!renamed.exists().await.unwrap());
}

#[tokio::test]
async fn redisson_init_args_rejects_bad_dimensions_and_probability() {
    let c = cms(&unique("cms")).await;
    assert!(matches!(c.init_by_dim(0, 5).await, Err(Error::Config(_))));
    assert!(matches!(
        c.init_by_dim(2000, 0).await,
        Err(Error::Config(_))
    ));
    for bad in [0.0, 1.0, -0.1, 1.5] {
        assert!(matches!(
            c.init_by_prob(bad, 0.01).await,
            Err(Error::Config(_))
        ));
        assert!(matches!(
            c.init_by_prob(0.001, bad).await,
            Err(Error::Config(_))
        ));
    }
    assert!(!c.exists().await.unwrap());
}

#[tokio::test]
async fn redis_7_has_no_count_min() {
    let c: Cms = common::client().await.count_min(unique("cms"));
    assert!(matches!(
        c.init_by_dim(10, 2).await,
        Err(Error::Unsupported(_))
    ));
}

// Own: the probabilistic objects of this round on a 3-master cluster of Redis 8.
#[tokio::test]
async fn every_sketch_runs_on_a_cluster() {
    let topology = common::topology::Topology::cluster_on("redis:8.10-alpine").await;
    let client = redissun::Client::builder()
        .url(topology.cluster_url())
        .build()
        .await
        .expect("could not connect to the cluster");
    let bf = client.bloom_filter_native(unique("bf"));
    assert!(bf.insert("a").await.unwrap());
    assert!(bf.contains("a").await.unwrap());
    let cf: redissun::CuckooFilter<String, JsonCodec> = client.cuckoo_filter(unique("cf"));
    cf.insert("a").await.unwrap();
    assert!(cf.remove("a").await.unwrap());
    let tk: redissun::TopK<String, JsonCodec> = client.top_k(unique("topk"));
    tk.init(3).await.unwrap();
    tk.insert("a").await.unwrap();
    assert_eq!(tk.list().await.unwrap(), ["a"]);
    let n = names(2);
    let (s, d): (Cms, Cms) = (
        client.count_min(n[0].clone()),
        client.count_min(n[1].clone()),
    );
    s.init_by_dim(100, 3).await.unwrap();
    d.init_by_dim(100, 3).await.unwrap();
    s.add_by("x", 3).await.unwrap();
    d.merge_from(&[n[0].as_str()], None).await.unwrap();
    assert_eq!(d.count("x").await.unwrap(), 3);
}
